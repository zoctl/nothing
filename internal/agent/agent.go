// Package agent runs everything one node does from one config file: a
// server when it's one of the servers, the node agent with its runtimes,
// the DNS zone and the ingress.
package agent

import (
	"bytes"
	"cmp"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/zoctl/nothing/internal/acme"
	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/ingress"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/privatefs"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// Config is /etc/nothing/agent.yaml.
type Config struct {
	Name      string `json:"name"`      // node name; the hostname when empty
	DataDir   string `json:"dataDir"`   // /var/lib/nothing
	Bind      string `json:"bind"`      // :4650
	Advertise string `json:"advertise"` // host:port others reach this agent on
	IP        string `json:"ip"`        // where services listen; advertise's host when empty
	// Servers are the servers' advertise addresses: all of them when the
	// cluster starts, any of them for a server joining later.
	Servers []string `json:"servers"`
	// Server makes this agent a server. One whose advertise address isn't
	// in Servers joins the running cluster through them.
	Server            bool                      `json:"server"`
	CapacityCeilings  map[string]server.Ceiling `json:"capacityCeilings,omitempty"`
	Namespaces        server.Namespaces         `json:"namespaces,omitempty"`
	OperatorRolesFile string                    `json:"operatorRolesFile,omitempty"`
	StageSigner       *server.StageSigner       `json:"stageSigner,omitempty"`
	WorkersFile       string                    `json:"workersFile,omitempty"`
	WorkerNetwork     *server.WorkerNetwork     `json:"workerNetwork,omitempty"`
	WorkerKeysFile    string                    `json:"workerKeysFile,omitempty"`
	Workers           server.Workers            `json:"-"`
	BackupTokenSHA256 string                    `json:"backupTokenSHA256,omitempty"`
	BackupKeysFile    string                    `json:"backupKeysFile,omitempty"`
	Token             string                    `json:"token,omitempty"`
	TokenFile         string                    `json:"tokenFile,omitempty"`
	TLS               *TLS                      `json:"tls,omitempty"`
	Labels            map[string]string         `json:"labels,omitempty"`
	Volumes           map[string]string         `json:"volumes,omitempty"`
	CPU               int                       `json:"cpu,omitempty"`    // millicores to offer; all when 0
	Memory            int                       `json:"memory,omitempty"` // MiB to offer; all when 0
	Disk              int32                     `json:"disk,omitempty"`
	IOPS              int32                     `json:"iops,omitempty"`
	RecoveryOnly      bool                      `json:"recoveryOnly,omitempty"`
	Pressure          map[string]int            `json:"pressure,omitempty"`
	// Cgroup is where instances' cgroups go on Linux, under cgroup v2's
	// mount: /nothing when empty, off for none (and no limits).
	Cgroup               string `json:"cgroup,omitempty"`
	RequireEmptyCgroup   bool   `json:"requireEmptyCgroup,omitempty"`
	TrialSoak            string `json:"trialSoak,omitempty"`
	ReportSecretVersions bool   `json:"reportSecretVersions,omitempty"`
	// Runtimes limits what runs here (exec, containerd, container); every
	// one found when empty.
	Runtimes   []string `json:"runtimes,omitempty"`
	Containerd *struct {
		Ctr       string `json:"ctr,omitempty"`       // found on PATH when empty
		Namespace string `json:"namespace,omitempty"` // k8s.io, where zgap imports images
	} `json:"containerd,omitempty"`
	Container *struct {
		CLI string `json:"cli,omitempty"` // Apple's container; found on PATH when empty
		// User runs it as that user, for an agent run as root: its services
		// live in their login session.
		User string `json:"user,omitempty"`
	} `json:"container,omitempty"`
	DNS       *Listen    `json:"dns,omitempty"`     // the cluster zone; 127.0.0.1:5354 when absent
	Ingress   *Listen    `json:"ingress,omitempty"` // HTTP routes; off when absent
	TCPRoutes []TCPRoute `json:"tcpRoutes,omitempty"`
	// Etcd serves etcd's v3 JSON API from the cluster's KV space, for
	// Patroni and the like; servers only, off when absent.
	Etcd   *Etcd   `json:"etcd,omitempty"`
	Tuning *Tuning `json:"tuning,omitempty"`
	// GC removes what runs here no longer use: durations, or off.
	GC *GC `json:"gc,omitempty"`

	Autoscalers      []Autoscaler    `json:"autoscalers,omitempty"`
	RunAutoscalers   ScaleController `json:"-" yaml:"-"`
	GitRepositories  []GitRepository `json:"gitRepositories,omitempty"`
	RunGitController GitController   `json:"-" yaml:"-"`
}

// GitController runs in control only, with the local server's ready term.
// It must stop and join all passes before returning on cancellation.
type GitController func(ctx context.Context, client *api.Client, pins []GitRepository, readyTerm func() uint64, logf func(string, ...any))

// GitRepository pins a reviewed policy. A pin alone never authorizes a write.
type GitRepository struct {
	Pin            string `json:"pin"`
	ApprovedCommit string `json:"approvedCommit,omitempty"`
}

// Don't accept case aliases, null or an explicit empty approval.
func (p *GitRepository) UnmarshalJSON(b []byte) error {
	var fields map[string]string
	if json.Unmarshal(b, &fields) != nil || fields["pin"] == "" {
		return errors.New("gitRepositories needs a pin per entry")
	}
	for k, v := range fields {
		if k != "pin" && (k != "approvedCommit" || !spec.ValidGitID(v)) {
			return errors.New("gitRepositories accepts only pin and an optional full approvedCommit")
		}
	}
	*p = GitRepository{Pin: fields["pin"], ApprovedCommit: fields["approvedCommit"]}
	return nil
}

type ScaleController func(ctx context.Context, client *api.Client, pins []Autoscaler, readyTerm func() uint64, logf func(string, ...any))

// Autoscaler pins an existing Service and limits what its replicated policy can request.
type Autoscaler struct {
	Name        string `json:"name"`
	UID         uint64 `json:"uid"`
	Max         int    `json:"max"`
	Apply       bool   `json:"apply,omitempty"`
	MetricsFile string `json:"metricsFile,omitempty"`
}

func (c *Config) checkAutoscalers() error {
	if c.Autoscalers == nil {
		return nil
	}
	if !c.Server || c.TLS == nil || c.TLS.Plain || server.IsWorkerToken(c.Token) || len(c.Autoscalers) == 0 || len(c.Autoscalers) > 16 {
		return errors.New("autoscalers requires a TLS server and 1 to 16 Service pins")
	}
	seen := map[string]bool{}
	for _, p := range c.Autoscalers {
		if spec.ValidName(p.Name, 50) != nil || seen[p.Name] || p.UID == 0 || p.Max < 1 || p.Max > 1024 || p.MetricsFile != "" && (!filepath.IsAbs(p.MetricsFile) || filepath.Clean(p.MetricsFile) != p.MetricsFile) {
			return errors.New("autoscalers needs distinct names, positive uid, max 1 to 1024 and an optional absolute metricsFile")
		}
		seen[p.Name] = true
	}
	return nil
}

func (c *Config) checkGitRepositories() error {
	if c.GitRepositories == nil {
		return nil
	}
	if !c.Server || c.TLS == nil || c.TLS.Plain || server.IsWorkerToken(c.Token) || c.WorkersFile != "" || len(c.Workers) != 0 || c.WorkerNetwork != nil || c.WorkerKeysFile != "" {
		return errors.New("gitRepositories requires a server with TLS without plain and no scoped workers")
	}
	if len(c.GitRepositories) == 0 || len(c.GitRepositories) > 8 {
		return errors.New("gitRepositories needs 1 to 8 pins")
	}
	seen := make(map[string]bool)
	for _, p := range c.GitRepositories {
		name, rest, _ := strings.Cut(p.Pin, "/")
		u, v, _ := strings.Cut(rest, "/")
		uid, ue := strconv.ParseUint(u, 10, 64)
		version, ve := strconv.ParseUint(v, 10, 64)
		if spec.ValidName(name, 50) != nil || seen[name] || ue != nil || ve != nil || uid == 0 || version < uid ||
			strconv.FormatUint(uid, 10) != u || strconv.FormatUint(version, 10) != v || p.ApprovedCommit != "" && !spec.ValidGitID(p.ApprovedCommit) {
			return errors.New("gitRepositories needs distinct NAME/UID/VERSION pins and optional full commit IDs")
		}
		seen[name] = true
	}
	return nil
}

type GC struct {
	Every  string `json:"every,omitempty"`  // 1h: how often it looks
	Images string `json:"images,omitempty"` // 72h: images the agent pulled that no run used for this long
	Files  string `json:"files,omitempty"`  // 24h: a finished instance's files, all but its logs, this long after
}

// gcAge is one of GC's fields: 0 for the default, -1 for off.
func gcAge(s string) (time.Duration, error) {
	switch s {
	case "":
		return 0, nil
	case "off":
		return -1, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%q: a duration like 24h, or off", s)
	}
	return d, nil
}

type Etcd struct {
	Listen string `json:"listen"`          // :2379
	Users  string `json:"users,omitempty"` // a Secret of user: password; no auth when empty
}

// TLS is the cluster's CA and this node's certificate and key (nothing
// cert makes them). With it the agent's API and etcd listeners speak
// TLS, and it reaches the others over HTTPS, trusting that CA only.
type TLS struct {
	CA   string `json:"ca"`
	Cert string `json:"cert"`
	Key  string `json:"key"`
	// Plain also takes plain HTTP, and falls back to it for a server
	// that doesn't speak TLS: for switching a running cluster over one
	// node at a time, and taken out again once every node has it.
	Plain bool           `json:"plain,omitempty"`
	Renew *RenewalPolicy `json:"renew,omitempty"`
}

type Listen struct {
	Listen       string     `json:"listen"`
	Domain       string     `json:"domain,omitempty"`       // DNS only: nothing
	H2C          bool       `json:"h2c,omitempty"`          // ingress only: HTTP/2 without TLS
	TLS          IngressTLS `json:"tls,omitzero"`           // ingress only, independent of cluster TLS
	SingleRoles  []string   `json:"singleRoles,omitempty"`  // DNS only: ROLE.SERVICE
	RequireFresh bool       `json:"requireFresh,omitempty"` // DNS only: entire zone
}

type IngressTLS struct {
	ACME  *acme.Config   `json:"acme,omitempty"`
	Cert  string         `json:"cert,omitempty"`
	Key   string         `json:"key,omitempty"`
	Renew *RenewalPolicy `json:"renew,omitempty"`
}

// An empty tls: block must not silently open a plaintext listener.
func (f *IngressTLS) UnmarshalJSON(b []byte) error {
	type files IngressTLS
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var pair files
	if err := dec.Decode(&pair); err != nil {
		return err
	}
	if pair.ACME != nil {
		if pair.Cert != "" || pair.Key != "" || pair.Renew != nil {
			return errors.New("ingress.tls.acme conflicts with cert, key and renew")
		}
		if err := pair.ACME.Validate(); err != nil {
			return err
		}
	} else if !filepath.IsAbs(pair.Cert) || !filepath.IsAbs(pair.Key) || filepath.Clean(pair.Cert) == filepath.Clean(pair.Key) {
		return errors.New("ingress.tls needs distinct absolute cert and key paths")
	}
	*f = IngressTLS(pair)
	return nil
}

type Tuning struct {
	HeartbeatTTL   string `json:"heartbeatTTL,omitempty"` // 30s
	GCAge          string `json:"gcAge,omitempty"`        // 15m
	NodeGC         string `json:"nodeGC,omitempty"`       // 24h
	ServerGC       string `json:"serverGC,omitempty"`     // off; a silent server leaves Raft after this
	RaftEvents     bool   `json:"raftEvents,omitempty"`
	DecisionEvents bool   `json:"decisionEvents,omitempty"`
	Audit          bool   `json:"audit,omitempty"`
}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Parse reads a config in YAML (or JSON), refusing unknown fields.
func Parse(b []byte) (*Config, error) {
	var raw any
	if err := yaml.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	if fields, ok := raw.(map[string]any); ok {
		for key, value := range fields {
			if strings.EqualFold(key, "autoscalers") {
				entries, ok := value.([]any)
				if !ok || key != "autoscalers" {
					return nil, errors.New("expected autoscalers with a list of pins")
				}
				for _, e := range entries {
					fields, _ := e.(map[string]any)
					for k, v := range fields {
						if v == nil || !slices.Contains([]string{"name", "uid", "max", "metricsFile", "apply"}, k) {
							return nil, errors.New("invalid autoscalers field")
						}
					}
				}
			}
			if strings.EqualFold(key, "trialSoak") {
				s, _ := value.(string)
				if d, err := time.ParseDuration(s); key != "trialSoak" || err != nil || d <= 0 {
					return nil, errors.New("trialSoak needs a positive duration like 10s")
				}
			}
			if strings.EqualFold(key, "gitRepositories") && (key != "gitRepositories" || value == nil) {
				return nil, errors.New("expected gitRepositories with a list of pins")
			}
		}
	}
	j, err := json.Marshal(raw)
	if err != nil {
		return nil, err
	}
	var c Config
	dec := json.NewDecoder(bytes.NewReader(j))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, errors.New(strings.TrimPrefix(err.Error(), "json: "))
	}
	return &c, c.fill()
}

func (c *Config) fill() error {
	if c.Disk < 0 || c.IOPS < 0 {
		return fmt.Errorf("disk and iops can't be negative")
	}
	for resource, percent := range c.Pressure {
		if !slices.Contains(spec.PressureConditions, resource+"Pressure") || percent < 1 || percent > 100 {
			return fmt.Errorf("pressure.%s: want cpu, memory, io or disk with a percentage from 1 to 100", resource)
		}
	}
	if c.Name == "" {
		h, err := os.Hostname()
		if err != nil {
			return err
		}
		c.Name = strings.ToLower(strings.Split(h, ".")[0])
	}
	if err := spec.ValidName(c.Name, 63); err != nil {
		return fmt.Errorf("name: %w", err)
	}
	if c.DataDir == "" {
		c.DataDir = "/var/lib/nothing"
	}
	if c.Bind == "" {
		c.Bind = ":4650"
	}
	if c.Advertise == "" {
		return errors.New("advertise is required: the host:port other agents reach this one on")
	}
	host, _, err := net.SplitHostPort(c.Advertise)
	if err != nil {
		return fmt.Errorf("advertise %q: %w", c.Advertise, err)
	}
	if c.IP == "" {
		c.IP = host
	}
	if len(c.Servers) == 0 {
		return errors.New("servers is required")
	}
	if c.TokenFile != "" {
		b, err := os.ReadFile(c.TokenFile)
		if err != nil {
			return err
		}
		c.Token = strings.TrimSpace(string(b))
	}
	if c.Token == "" {
		return errors.New("token or tokenFile is required")
	}
	for name, limit := range c.CapacityCeilings {
		if !c.Server || spec.ValidName(name, 63) != nil || limit.CPU < 1 || limit.Memory < 1 {
			return errors.New("capacityCeilings needs a server, valid node names and positive cpu and memory")
		}
	}
	if err := c.checkGitRepositories(); err != nil {
		return err
	}
	if err := c.checkAutoscalers(); err != nil {
		return err
	}
	if err := c.Namespaces.Validate(c.Token, c.Server && c.TLS != nil && !c.TLS.Plain); err != nil {
		return err
	}
	if err := server.ValidateOperatorRoles(c.OperatorRolesFile, c.Token, c.Server && c.TLS != nil && !c.TLS.Plain); err != nil {
		return err
	}
	if err := c.StageSigner.Validate(c.Token, c.Server && c.TLS != nil && !c.TLS.Plain); err != nil {
		return err
	}
	if err := server.ValidateBackup(c.Token, c.BackupTokenSHA256, c.BackupKeysFile, c.Server && c.TLS != nil && !c.TLS.Plain); err != nil {
		return err
	}
	if c.WorkersFile != "" {
		b, err := os.ReadFile(c.WorkersFile)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(b, &c.Workers); err != nil || len(c.Workers) == 0 {
			return errors.New("workersFile needs a nonempty JSON map of worker enrollments")
		}
	}
	if c.WorkerKeysFile != "" && len(c.Workers) == 0 && c.WorkerNetwork == nil {
		return errors.New("workerKeysFile requires workersFile or workerNetwork")
	}
	if len(c.Workers) != 0 || c.WorkerNetwork != nil {
		if !c.Server || c.TLS == nil || c.TLS.Plain {
			return errors.New("workers needs server: true and TLS without plain")
		}
		if _, ok := c.Workers[c.Name]; ok || c.WorkerNetwork.Reserved(c.Name) {
			return errors.New("a server cannot enroll itself as a worker")
		}
		if c.Etcd != nil && c.Etcd.Users == "" {
			return errors.New("workers needs authentication on the etcd gateway")
		}
		if err := c.WorkerNetwork.Validate(c.Advertise, c.Servers, c.Workers, c.WorkerKeysFile); err != nil {
			return err
		}
	}
	if err := c.checkRenewals(); err != nil {
		return err
	}
	if server.IsWorkerToken(c.Token) {
		if c.TokenFile == "" || !server.ValidWorkerToken(c.Token) || c.Server || slices.Contains(c.Servers, c.Advertise) {
			return errors.New("a worker credential needs a valid tokenFile on a non-server")
		}
		if c.TLS == nil || c.TLS.Plain {
			return errors.New("a worker credential needs TLS without plain")
		}
		if c.RecoveryOnly {
			return errors.New("recoveryOnly not available on scoped workers")
		}
		if len(c.TCPRoutes) > 0 {
			return errors.New("tcpRoutes not available on scoped workers")
		}
		if c.Ingress != nil && c.Ingress.TLS.ACME != nil {
			return errors.New("ACME ingress unavailable on scoped workers")
		}
		// The packaged defaults enable both listeners. A scoped watch
		// doesn't carry routing or service discovery data.
		c.Ingress = nil
		c.DNS = &Listen{Listen: "off"}
	}
	if err := validateTCP(c.TCPRoutes); err != nil {
		return err
	}
	for _, r := range c.Runtimes {
		switch r {
		case spec.RuntimeExec, spec.RuntimeContainerd, spec.RuntimeContainer:
		default:
			return fmt.Errorf("runtimes: %q isn't exec, containerd or container", r)
		}
	}
	if c.DNS == nil {
		c.DNS = &Listen{Listen: "127.0.0.1:5354"}
	} else if c.DNS.H2C {
		return errors.New("h2c is only supported on ingress")
	} else if c.DNS.TLS != (IngressTLS{}) {
		return errors.New("dns doesn't support tls")
	}
	if c.Ingress != nil && c.Ingress.SingleRoles != nil {
		return errors.New("singleRoles is only supported on dns")
	}
	if l := c.Ingress; l != nil && l.H2C && l.TLS != (IngressTLS{}) {
		return errors.New("ingress.tls conflicts with h2c")
	}
	if c.Ingress != nil && c.Ingress.RequireFresh || c.DNS.RequireFresh && (c.DNS.Listen == "" || c.DNS.Listen == "off") {
		return errors.New("requireFresh needs an enabled DNS listener and is not supported on ingress")
	}
	if len(c.DNS.SingleRoles) > 0 {
		if c.DNS.Listen == "" || c.DNS.Listen == "off" {
			return errors.New("dns.singleRoles needs dns.listen")
		}
		seen := map[string]bool{}
		for _, name := range c.DNS.SingleRoles {
			role, service, _ := strings.Cut(name, ".")
			if seen[name] || service == "node" || spec.ValidName(role, 63) != nil || spec.ValidName(service, 50) != nil {
				return errors.New("dns.singleRoles needs distinct role.service names like primary.pg outside the node namespace")
			}
			seen[name] = true
		}
	}
	if g := c.Cgroup; g != "" && g != "off" && (!strings.HasPrefix(g, "/") || g == "/" || path.Clean(g) != g) {
		return fmt.Errorf("cgroup %q: a path like /nothing, or off", g)
	}
	if c.RequireEmptyCgroup && c.Cgroup == "off" {
		return errors.New("requireEmptyCgroup needs cgroup enabled")
	}
	if c.Etcd != nil && !c.Server {
		return errors.New("etcd needs server: true")
	}
	if t := c.TLS; t != nil && (t.CA == "" || t.Cert == "" || t.Key == "") {
		return errors.New("tls needs ca, cert and key")
	}
	if g := c.GC; g != nil {
		for name, v := range map[string]string{"every": g.Every, "images": g.Images, "files": g.Files} {
			if _, err := gcAge(v); err != nil {
				return fmt.Errorf("gc.%s: %w", name, err)
			}
		}
	}
	return nil
}

func (l *Listen) ingressServer(handler http.Handler) *http.Server {
	s := &http.Server{Addr: cmp.Or(l.Listen, ":8080"), Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	if cfg := l.TLS.ACME; cfg != nil {
		// SNI alone doesn't constrain HTTP/2 :authority or HTTP/1.1 Host.
		s.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			host := r.Host
			if h, _, err := net.SplitHostPort(host); err == nil {
				host = h
			}
			if !strings.EqualFold(host, cfg.Host) {
				w.WriteHeader(http.StatusMisdirectedRequest)
				return
			}
			handler.ServeHTTP(w, r)
		})
	}
	if l.H2C {
		s.Protocols = new(http.Protocols)
		s.Protocols.SetHTTP1(true)
		s.Protocols.SetUnencryptedHTTP2(true)
	}
	return s
}

func (c *Config) scheme() string {
	if c.TLS != nil {
		return "https"
	}
	return "http"
}

// HTTPClient is the client agents use to reach each other.
func (c *Config) HTTPClient() (*http.Client, error) {
	tr, err := c.transport(nil)
	if err != nil {
		return nil, err
	}
	client := &http.Client{Transport: tr}
	if server.IsWorkerToken(c.Token) || len(c.Workers) > 0 || c.WorkerNetwork != nil {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	return client, nil
}

// runtimes finds what can run here: exec always, then containerd and
// Apple's container when their CLI is there and answers. A container CLI
// that's there but doesn't answer yet comes back in later, to be tried
// until it does.
func (c *Config) runtimes(ctx context.Context, logf func(string, ...any)) (out, later []node.Runtime) {
	want := func(name string) bool { return len(c.Runtimes) == 0 || slices.Contains(c.Runtimes, name) }
	if want(spec.RuntimeExec) {
		out = append(out, node.ExecRuntime())
	}
	if want(spec.RuntimeContainerd) {
		ctr, ns := "", "k8s.io"
		if c.Containerd != nil {
			ctr = c.Containerd.Ctr
			if c.Containerd.Namespace != "" {
				ns = c.Containerd.Namespace
			}
		}
		if ctr == "" {
			ctr, _ = exec.LookPath("ctr")
		}
		if ctr != "" {
			if err := probe(ctx, ctr, "version"); err == nil {
				runc, err := node.RuncLink(c.DataDir)
				if err != nil {
					logf("containerd: runc link: %v (containers get ctr's 1024 open files)", err)
				}
				out = append(out, node.ContainerdRunc(ctr, ns, runc))
			} else if len(c.Runtimes) > 0 {
				logf("containerd: %v", err)
			}
		}
	}
	if want(spec.RuntimeContainer) {
		cli, as := "", ""
		if c.Container != nil {
			cli, as = c.Container.CLI, c.Container.User
		}
		if cli == "" {
			cli, _ = exec.LookPath("container")
		}
		if cli != "" {
			rt, err := node.AppleContainer(cli), error(nil)
			if as != "" {
				rt, err = node.AppleContainerAs(cli, as)
			}
			switch {
			case err != nil:
				logf("container: %v", err)
			case rt.(node.Prober).Probe(ctx) == nil:
				out = append(out, rt)
			default:
				logf("container: not answering yet (container system start?); trying every %v", laterEvery)
				later = append(later, rt)
			}
		}
	}
	return out, later
}

var laterEvery = 30 * time.Second

// await adds rt to ag once it answers.
func await(ctx context.Context, ag *node.Agent, rt node.Runtime, logf func(string, ...any)) {
	t := time.NewTicker(laterEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := rt.(node.Prober).Probe(pctx)
		cancel()
		if err == nil {
			ag.AddRuntime(rt)
			logf("%s answers now; runtimes %s", rt.Name(), strings.Join(ag.RuntimeNames(), ","))
			return
		}
	}
}

func probe(ctx context.Context, name string, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %v: %s", filepath.Base(name), strings.Join(args, " "), err, bytes.TrimSpace(out))
	}
	return nil
}

func duration(s string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(s); err == nil {
		return d
	}
	return def
}

// A scoped worker has no general API. A legacy node also accepts the
// cluster token so older servers can still reach its agent during upgrades.
func (c *Config) handler(srv *server.Server, local, api http.Handler) http.Handler {
	top := http.NewServeMux()
	top.Handle("/v1/agent/", local)
	top.Handle("/", api)
	var h http.Handler
	if srv != nil {
		h = srv.Authenticated(top)
	} else {
		h = server.Auth(c.Token, top)
	}
	if c.TLS == nil {
		return h
	}
	callback := []byte("Bearer " + server.CallbackToken(c.Token, c.Name))
	scoped := server.IsWorkerToken(c.Token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS != nil && strings.HasPrefix(r.URL.Path, "/v1/agent/") && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), callback) == 1 {
			local.ServeHTTP(w, r)
			return
		}
		if scoped {
			http.Error(w, "bad callback credential", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// Run starts the agent and runs until ctx ends.
func Run(ctx context.Context, c *Config, version string) error {
	return RunPart(ctx, c, version, "")
}

// RunPart lets systemd keep the workload supervisor running across changes
// to the API, Raft and controllers. Standalone agents still run both.
func RunPart(ctx context.Context, c *Config, version, part string) error {
	return runPart(ctx, c, version, part, nil)
}

func runPart(ctx context.Context, c *Config, version, part string, acceptTrial func(context.Context) error) error {
	if part != "" && part != "control" && part != "supervisor" {
		return fmt.Errorf("unknown agent part %q", part)
	}
	activated, err := supervisorSockets(c, part, false)
	if err != nil {
		return err
	}
	if activated != nil {
		defer activated.close()
	}
	return servePart(ctx, c, version, part, acceptTrial, nil, activated, nil)
}

func servePart(ctx context.Context, c *Config, version, part string, acceptTrial func(context.Context) error, handoff *node.Handoff, activated *sockets, supervisor net.Listener) error {
	control, supervise := part != "supervisor", part != "control"
	if control && c.Autoscalers != nil {
		if err := c.checkAutoscalers(); err != nil {
			return err
		}
		if c.RunAutoscalers == nil {
			return errors.New("autoscale controller unavailable")
		}
	}
	if control && c.GitRepositories != nil {
		if err := c.checkGitRepositories(); err != nil {
			return err
		}
		if c.RunGitController == nil {
			return errors.New("gitRepositories controller unavailable")
		}
	}
	// A rescue parent holds the lock and the callback listener across
	// supervisor death. Other split supervisors must not sweep in the gap.
	if !control && supervisor == nil {
		lock, err := privatefs.LockDir(filepath.Dir(supervisorSocket), "supervisor")
		if err != nil {
			return err
		}
		defer lock.Close()
	}
	logger := log.New(os.Stderr, "", log.LstdFlags)
	logf := logger.Printf
	if err := os.MkdirAll(c.DataDir, 0o711); err != nil {
		return err
	}
	hc, err := c.HTTPClient()
	if err != nil {
		return err
	}
	var ingressTLS *tls.Config
	var issuer *acme.Manager
	if supervise && c.Ingress != nil {
		if cfg := c.Ingress.TLS.ACME; cfg != nil {
			issuer, err = acme.Open(*cfg)
			if err != nil {
				return fmt.Errorf("ingress ACME: %w", err)
			}
			defer issuer.Close()
			ingressTLS = issuer.TLSConfig()
		} else if ingressTLS, err = c.Ingress.TLS.server(); err != nil {
			return fmt.Errorf("ingress: %w", err)
		}
	}
	var tc *tls.Config
	plain := false
	if control && c.TLS != nil {
		if tc, err = c.TLS.server(); err != nil {
			return err
		}
		if plain = c.TLS.Plain; plain {
			logf("tls: plain HTTP is taken too (tls.plain), for as long as the cluster is switching")
		}
	}
	mux := http.NewServeMux()
	var srv *server.Server
	if control && c.Server {
		cfg := server.Config{
			ID: c.Advertise, Peers: c.Servers, Dir: filepath.Join(c.DataDir, "raft"), Token: c.Token,
			HTTP: hc, Scheme: c.scheme(), Logf: logf, Workers: c.Workers, WorkerKeysFile: c.WorkerKeysFile,
			CapacityCeilings:  c.CapacityCeilings,
			Namespaces:        c.Namespaces,
			StageSigner:       c.StageSigner,
			OperatorRolesFile: c.OperatorRolesFile,
			WorkerNetwork:     c.WorkerNetwork,
			PlainFallback:     plain,
			BackupTokenSHA256: c.BackupTokenSHA256,
			BackupKeysFile:    c.BackupKeysFile,
		}
		if tc != nil {
			cfg.CertEnds = func() time.Time { return certEnds(tc) }
		}
		if t := c.Tuning; t != nil {
			cfg.HeartbeatTTL = duration(t.HeartbeatTTL, 0)
			cfg.GCAge = duration(t.GCAge, 0)
			cfg.NodeGC = duration(t.NodeGC, 0)
			cfg.ServerGC = duration(t.ServerGC, 0)
			cfg.RaftEvents = t.RaftEvents
			cfg.DecisionEvents = t.DecisionEvents
			cfg.Audit = t.Audit
		}
		if srv, err = server.New(cfg); err != nil {
			return err
		}
		defer srv.Close()
		if !slices.Contains(srv.Raft().Peers(), c.Advertise) {
			var seeds []string
			for _, s := range c.Servers {
				if s != c.Advertise {
					seeds = append(seeds, c.scheme()+"://"+s)
				}
			}
			go srv.Join(ctx, seeds)
		}
		mux.Handle("/v1/", srv.Handler())
	} else {
		mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, `{"error":"this agent isn't a server"}`, http.StatusMisdirectedRequest)
		})
	}

	ctx, cancel := context.WithCancel(ctx)
	var tcpServers sync.WaitGroup
	defer tcpServers.Wait()
	defer cancel()
	errc := make(chan error, 4+len(c.TCPRoutes))
	var ingressSrv *http.Server
	ingressReady := make(chan struct{})
	startIngress := func(ln net.Listener) {
		go func() { errc <- serve(ingressSrv, ln, ingressTLS, false) }()
		close(ingressReady)
	}
	var ag *node.Agent
	var later []node.Runtime
	var router *ingress.Router
	var zone *dns.Zone
	if supervise {
		var addrs []string
		if c.Server {
			addrs = append(addrs, c.scheme()+"://"+c.Advertise) // ask ourselves first
		}
		for _, s := range c.Servers {
			if s != c.Advertise {
				addrs = append(addrs, c.scheme()+"://"+s)
			}
		}
		apiClient := &api.Client{Addrs: addrs, HTTP: hc, Token: c.Token}

		if c.Ingress != nil {
			router = ingress.New(ingress.Config{Node: c.Name, Logf: logf, HealthContext: ctx})
			ingressSrv = c.Ingress.ingressServer(router)
		}
		if c.DNS.RequireFresh {
			zone = dns.NewFresh(c.DNS.Domain, c.DNS.SingleRoles...)
		} else {
			zone = dns.New(c.DNS.Domain, 0, c.DNS.SingleRoles...)
		}
		var rts []node.Runtime
		rts, later = c.runtimes(ctx, logf)
		// A nil list would make node.New auto-detect other runtimes.
		if handoff != nil && len(rts) != len(c.Runtimes) {
			return errors.New("handoff runtime unavailable")
		}
		ncfg := node.Config{
			Name: c.Name, IP: c.IP, Address: c.Advertise, Labels: c.Labels, Volumes: c.Volumes,
			CPU: c.CPU, Memory: c.Memory, Version: version, DataDir: c.DataDir, API: apiClient,
			Disk: c.Disk, IOPS: c.IOPS, RecoveryOnly: c.RecoveryOnly,
			Runtimes: rts, Zone: zone, Logf: logf, Cgroup: cmp.Or(c.Cgroup, "/nothing"),
			Pressure:             c.Pressure,
			RequireEmptyCgroup:   c.RequireEmptyCgroup,
			ReportSecretVersions: c.ReportSecretVersions,
			AcceptTrial:          acceptTrial,
			Handoff:              handoff,
		}
		if c.Cgroup == "off" {
			ncfg.Cgroup = ""
		}
		if g := c.GC; g != nil {
			ncfg.GCEvery, _ = gcAge(g.Every)
			ncfg.GCImages, _ = gcAge(g.Images)
			ncfg.GCFiles, _ = gcAge(g.Files)
		}
		exe, _ := os.Executable()
		if handoff != nil && handoff.InstalledPath != "" {
			exe = handoff.InstalledPath
		}
		var traffic *upgradeTraffic
		if mode := os.Getenv("NOTHING_UPGRADE_IDLE"); part == "supervisor" && (mode == "1" || mode == "fleet") {
			ncfg.FleetOnly = mode == "fleet"
			ncfg.UpgradeIdle = func() bool { return liveControl(exe, controlVersion) }
			traffic = &upgradeTraffic{}
			ncfg.TrafficIdle = traffic.idle
			if ingressSrv != nil {
				ingressSrv.Handler = traffic.ingress(ingressSrv.Handler)
			}
		}
		if len(c.TCPRoutes) > 0 {
			var proxies tcpProxies
			for _, r := range c.TCPRoutes {
				p := &tcpProxy{route: r, dial: (&net.Dialer{}).DialContext, traffic: traffic}
				proxies = append(proxies, p)
				logf("TCP %s to Service/%s port %s", r.Listen, r.Service, r.Port)
			}
			if activated != nil && len(activated.routes) != 0 {
				ncfg.OnEndpoints = activated.serveRoutes(ctx, proxies, &tcpServers, errc)
			} else {
				for _, p := range proxies {
					ln, err := net.Listen("tcp", p.route.Listen)
					if err != nil {
						return fmt.Errorf("tcpRoutes: %w", err)
					}
					tcpServers.Go(func() { errc <- p.serve(ctx, ln) })
				}
				ncfg.OnEndpoints = proxies.update
			}
		}
		if router != nil {
			ncfg.OnSync = router.Update
			ncfg.CanaryReports = router.CanaryReports
		}
		if activated != nil && (activated.udp != nil || activated.ingress != nil) {
			ncfg.OnSync = afterFirstWatch(ncfg.OnSync, func() {
				if ctx.Err() != nil {
					return
				}
				if activated.udp != nil {
					go zone.Serve(ctx, activated.udp, activated.tcp)
				}
				if activated.ingress != nil {
					startIngress(activated.ingress)
				}
				logf("serving systemd DNS or ingress sockets after first watch")
			})
		}
		if part == "supervisor" {
			ncfg.ControlVersion = controlVersion
		}
		ncfg.InstalledVersion = installedProbe(exe, runningBinary(), version, ncfg.ControlVersion)
		ag = node.New(ncfg)
	}
	var handler http.Handler
	var ln net.Listener
	if !control {
		handler = ag.Handler()
		ln = supervisor
		if ln == nil {
			ln, err = listenSupervisor(supervisorSocket)
		}
	} else {
		var local http.Handler
		if supervise {
			local = ag.Handler()
		} else {
			local = supervisorProxy(supervisorSocket)
		}
		handler = c.handler(srv, local, mux)
		ln, err = net.Listen("tcp", c.Bind)
	}
	hs := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	if err != nil {
		return err
	}
	defer ln.Close()
	go func() { errc <- serve(hs, ln, tc, plain) }()
	logf("nothing %s agent %s %s on %s", version, c.Name, part, ln.Addr())

	for _, rt := range later {
		go await(ctx, ag, rt, logf)
	}

	if supervise && activated == nil && c.DNS.Listen != "" && c.DNS.Listen != "off" {
		pc, err := net.ListenPacket("udp", c.DNS.Listen)
		if err != nil {
			return fmt.Errorf("dns: %w", err)
		}
		tl, err := net.Listen("tcp", c.DNS.Listen)
		if err != nil {
			pc.Close()
			return fmt.Errorf("dns: %w", err)
		}
		go zone.Serve(ctx, pc, tl)
		logf("dns for %s. on %s", zone.Domain(), c.DNS.Listen)
	}

	var etcdSrv *http.Server
	if srv != nil && c.Etcd != nil {
		listen := cmp.Or(c.Etcd.Listen, ":2379")
		_, port, err := net.SplitHostPort(listen)
		if err != nil {
			return fmt.Errorf("etcd: %w", err)
		}
		etcdSrv = &http.Server{Addr: listen, ReadHeaderTimeout: 10 * time.Second,
			Handler: srv.EtcdHandler(server.EtcdConfig{Users: c.Etcd.Users, Port: port})}
		el, err := net.Listen("tcp", listen)
		if err != nil {
			return fmt.Errorf("etcd: %w", err)
		}
		go func() { errc <- serve(etcdSrv, el, tc, plain) }()
		logf("etcd v3 API on %s", listen)
	}

	if ingressSrv != nil && activated == nil {
		listen := ingressSrv.Addr
		il, err := net.Listen("tcp", listen)
		if err != nil {
			return err
		}
		startIngress(il)
		logf("ingress on %s", listen)
	}

	if part == "control" {
		if err := os.WriteFile(controlVersion, []byte(version), 0600); err != nil {
			return err
		}
		defer os.Remove(controlVersion)
		if fi := runningBinary(); fi != nil {
			_ = os.WriteFile(controlVersion+".id", []byte(binaryStamp(fi, version)), 0600)
			defer os.Remove(controlVersion + ".id")
			if err := os.WriteFile(controlVersion+".pid", []byte(fmt.Sprint(os.Getpid())), 0600); err == nil {
				defer os.Remove(controlVersion + ".pid")
				// An older control can report a version but not accept the handoff flags.
				for _, capability := range []string{".handoff", ".handoff-ctr", ".handoff-sockets", ".handoff-set", fallbackCapability} {
					if err := os.WriteFile(controlVersion+capability, []byte(handoffStamp(fi, version)), 0600); err == nil {
						defer os.Remove(controlVersion + capability)
					}
				}
			}
		}
	}
	// Only control writes certificates signed by the cluster CA.
	if control && c.hasRenewals() {
		done := make(chan struct{})
		go func() { defer close(done); c.renewCertificates(ctx, hc, logf) }()
		defer func() { <-done }()
	}
	var controllers sync.WaitGroup
	if issuer != nil {
		// The supervisor owns the listener that answers TLS-ALPN challenges.
		controllers.Go(func() {
			select {
			case <-ingressReady:
				issuer.Run(ctx, logf)
			case <-ctx.Done():
			}
		})
	}
	if srv != nil && len(c.Autoscalers) != 0 {
		client := &api.Client{Addrs: []string{"https://" + c.Advertise}, HTTP: hc, Token: c.Token}
		controllers.Go(func() { c.RunAutoscalers(ctx, client, c.Autoscalers, srv.Raft().ReadyTerm, logf) })
	}
	if srv != nil && len(c.GitRepositories) != 0 {
		// Never fail over a controller request to a different server.
		client := &api.Client{Addrs: []string{"https://" + c.Advertise}, HTTP: hc, Token: c.Token}
		controllers.Go(func() {
			c.RunGitController(ctx, client, c.GitRepositories, srv.Raft().ReadyTerm, logf)
		})
	}
	agentDone := make(chan error, 1)
	if supervise {
		go func() { agentDone <- ag.Run(ctx) }()
	}
	select {
	case <-ctx.Done():
	case err = <-errc:
		cancel()
	case err = <-agentDone:
		supervise = false
		cancel()
	}
	controllers.Wait()
	if activated != nil && activated.ingress != nil {
		// Leave the backlog to systemd while local workloads stop. Shutdown
		// below still gives accepted requests time to finish.
		activated.ingress.Close()
	}
	if supervise {
		if e := <-agentDone; err == nil {
			err = e
		}
	}
	// Raft goes before the listeners: once they stop taking the leader's
	// heartbeats, a server still in Raft would time out and campaign for
	// as long as Shutdown waits, moving the cluster to a new term.
	if srv != nil {
		srv.Close()
	}
	shut, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()
	hs.Shutdown(shut)
	if ingressSrv != nil {
		ingressSrv.Shutdown(shut)
	}
	if etcdSrv != nil {
		etcdSrv.Close() // watches never end on their own
	}
	if errors.Is(err, http.ErrServerClosed) || errors.Is(err, context.Canceled) {
		err = nil
	}
	return err
}
