package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Workers is keyed by node name. Every field used for placement comes
// from the administrator, not from the holder of the bearer token.
type Workers map[string]Worker

type Worker struct {
	TokenSHA256   string `json:"tokenSHA256,omitempty"`
	expires       time.Time
	keyRevision   uint64
	WorkspaceOnly bool `json:"workspaceOnly,omitempty"`
	workspaceRun  string
	Address       string            `json:"address"`
	IP            string            `json:"ip"`
	Labels        map[string]string `json:"labels,omitempty"`
	OS            string            `json:"os"`
	Arch          string            `json:"arch"`
	Runtimes      []string          `json:"runtimes"`
	Volumes       map[string]string `json:"volumes,omitempty"`
	CPU           int               `json:"cpu"`
	Memory        int               `json:"memory"`
	Disk          int32             `json:"disk,omitempty"`
	IOPS          int32             `json:"iops,omitempty"`
}

func (ws Workers) Validate(id string, peers []string, keysFile string) error {
	if keysFile != "" && len(ws) == 0 {
		return errors.New("workerKeysFile requires workersFile")
	}
	if err := ws.validatePlacements(id, peers, keysFile != ""); err != nil {
		return err
	}
	if keysFile != "" {
		var keys workerKeyCache
		if keys.load(keysFile, ws) == nil {
			return errWorkerKeys
		}
	}
	return nil
}

func (ws Workers) validatePlacements(id string, peers []string, expiring bool) error {
	hashes, addresses := map[string]bool{}, map[string]bool{}
	for name, w := range ws {
		if err := spec.ValidName(name, 63); err != nil {
			return fmt.Errorf("workers: %w", err)
		}
		if !expiring {
			if w.WorkspaceOnly {
				return errors.New("workspaceOnly needs workerKeysFile")
			}
			if !hex256(w.TokenSHA256) || hashes[w.TokenSHA256] {
				return fmt.Errorf("workers.%s: need a unique lower-case tokenSHA256", name)
			}
			hashes[w.TokenSHA256] = true
		} else if w.TokenSHA256 != "" {
			return errors.New("omit tokenSHA256 in workersFile when using workerKeysFile")
		}
		addr, err := netip.ParseAddrPort(w.Address)
		ip, ipErr := netip.ParseAddr(w.IP)
		if err != nil || addr.Port() == 0 || addr.String() != w.Address || addr.Addr().IsUnspecified() ||
			ipErr != nil || ip.IsUnspecified() || addresses[w.Address] || w.Address == id || slices.Contains(peers, w.Address) {
			return fmt.Errorf("workers.%s: need a distinct non-server IP:port address and an ip", name)
		}
		addresses[w.Address] = true
		if w.OS == "" || w.Arch == "" || w.CPU <= 0 || w.Memory <= 0 || len(w.Runtimes) == 0 {
			return fmt.Errorf("workers.%s: need os, arch, positive cpu and memory and runtimes", name)
		}
		if w.Disk < 0 || w.IOPS < 0 {
			return fmt.Errorf("workers.%s: disk and iops can't be negative", name)
		}
		for _, rt := range w.Runtimes {
			switch rt {
			case spec.RuntimeExec, spec.RuntimeContainerd, spec.RuntimeContainer:
			default:
				return fmt.Errorf("workers.%s: invalid runtime", name)
			}
		}
	}
	return nil
}

func hex256(s string) bool {
	if len(s) != 64 || strings.ToLower(s) != s {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// The prefix lets a worker reject an unsafe local configuration before
// its first request, without another flag or access to the cluster token.
const workerPrefix = "worker-v1."

func IsWorkerToken(token string) bool { return strings.HasPrefix(token, workerPrefix) }
func ValidWorkerToken(token string) bool {
	return IsWorkerToken(token) && hex256(strings.TrimPrefix(token, workerPrefix))
}

func tokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (s *Server) workerName(r *http.Request, token string) string {
	if r.TLS == nil || !ValidWorkerToken(token) || len(r.Header.Values("Authorization")) != 1 {
		return ""
	}
	name := ""
	hash := tokenHash(token)
	active := s.activeWorkers()
	now := time.Now()
	for n, worker := range active {
		if subtle.ConstantTimeCompare([]byte(hash), []byte(worker.TokenSHA256)) == 1 && worker.validAt(now) {
			name = n
		}
	}
	return name
}

func (s *Server) workerOperation(r *http.Request, name string) http.HandlerFunc {
	path := r.URL.EscapedPath()
	switch {
	case r.Method == "POST" && path == "/v1/nodes/"+name+"/heartbeat":
		return s.handleHeartbeat
	case r.Method == "POST" && path == "/v1/nodes/"+name+"/status":
		return s.handleStatus
	case r.Method == "GET" && path == "/v1/watch":
		return s.workerWatch
	}
	return nil
}

// WithWorkers routes authenticated worker requests directly to three
// handlers. Never promote a worker to the general API, even on a follower:
// the leader authenticates the original bearer again.
func (s *Server) WithWorkers(other http.Handler) http.Handler {
	if len(s.cfg.Workers) == 0 && s.cfg.WorkerNetwork == nil {
		return other
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || !IsWorkerToken(token) {
			other.ServeHTTP(w, r)
			return
		}
		name := s.workerName(r, token)
		if name == "" {
			writeErr(w, http.StatusUnauthorized, errors.New("invalid worker credential"))
			return
		}
		serve := s.workerOperation(r, name)
		if serve == nil {
			writeErr(w, http.StatusForbidden, errors.New("not a worker operation"))
			return
		}
		s.onLeader(func(w http.ResponseWriter, r *http.Request) {
			if !s.raft.Ready() {
				writeErr(w, http.StatusServiceUnavailable, errStarting)
				return
			}
			// Don't let an enrollment take over another machine's existing assignments.
			if o := s.store.Get(spec.KindNode, name); o != nil {
				n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
				placement, _ := s.placement(name)
				if err != nil || n.Status.Address != placement.Address || (n.Status.WorkspaceRun != "") != placement.WorkspaceOnly || n.Status.Enrolled != s.cfg.WorkerNetwork.Reserved(name) {
					writeErr(w, http.StatusForbidden, errors.New("node address or workspace scope conflicts with enrollment"))
					return
				}
			} else if s.cfg.WorkerNetwork.Reserved(name) && (r.Method == "GET" || !strings.HasSuffix(r.URL.Path, "/heartbeat")) {
				writeErr(w, http.StatusForbidden, errors.New("heartbeat required before worker access"))
				return
			}
			r.SetPathValue("name", name)
			serve(w, r.WithContext(context.WithValue(r.Context(), auditActorKey{}, "worker/"+name)))
		})(w, r)
	})
}

func (s *Server) workspaceActive(name, pin string) bool {
	run, _, _ := strings.Cut(pin, "/")
	o := s.store.Get(spec.KindRun, run)
	if o == nil || run+"/"+strconv.FormatUint(o.UID, 10) != pin {
		return false
	}
	r, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
	return err == nil && spec.WorkspaceActive(r, name)
}

// Check expiry and cancellation again against the applied prefix without
// reading the key file under the Raft lock.
func (s *Server) workerGuard(name string, worker Worker) func() error {
	if worker.expires.IsZero() && worker.workspaceRun == "" {
		return nil
	}
	return func() error {
		if worker.keyRevision != s.workerKeys.revision.Load() || !time.Now().Before(worker.expires) ||
			worker.workspaceRun != "" && !s.workspaceActive(name, worker.workspaceRun) {
			return store.ErrConflict
		}
		return nil
	}
}

func (s *Server) workerWatch(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	isolated := s.tenants.workers[name] != ""
	if isolated && r.URL.Query().Get("sandbox") != "1" {
		writeErr(w, 403, errors.New("tenant worker requires sandbox support"))
		return
	}
	kinds := []string{spec.KindNode, spec.KindInstance, spec.KindSecret, spec.KindConfig}
	placement, _ := s.placement(name)
	dedicated := placement.WorkspaceOnly
	if dedicated {
		kinds = append(kinds, spec.KindRun)
	}
	s.wait(r, kinds...)
	var pin string
	if dedicated {
		worker, ok := s.workerScope(w, r)
		if !ok {
			return
		}
		pin = worker.workspaceRun
	}
	asked, _ := strconv.ParseUint(r.URL.Query().Get("index"), 10, 64)
	// A changed assignment can grant or revoke a key without changing
	// the source object's version. Send a full projection, never a delta.
	for range raceTries {
		if !s.raft.Ready() {
			break
		}
		index := s.store.KindIndex(kinds...)
		// The key file isn't part of the watch index. Always send a full
		// projection for a dedicated worker, empty when its run ends.
		out := node.Watch{Index: index, Unchanged: !isolated && !dedicated && index != 0 && asked == index && r.URL.Query().Get("unchanged") != ""}
		if !out.Unchanged && (!dedicated || s.workspaceActive(name, pin)) {
			out.Objects = s.workerObjects(name, pin)
		}
		// A long poll can outlive the key. Check it again before returning
		// even an unchanged response, which extends the agent's lease.
		if current, ok := s.workerScope(w, r); !ok {
			return
		} else if current.workspaceRun != pin {
			break
		}
		// Don't mix an old grant with new data from a later write.
		if index == s.store.KindIndex(kinds...) && s.raft.Ready() {
			writeJSON(w, index, out)
			return
		}
	}
	writeErr(w, http.StatusServiceUnavailable, errors.New("retry worker watch"))
}

// Lost stable instances can resume in place. A completed job, however,
// must not acquire future versions of credentials by reporting itself live.
func finished(st *spec.InstanceStatus) bool {
	return st.Terminal() && st.Phase != spec.PhaseLost
}
func (s *Server) workerObjects(name, pin string) []*spec.Object {
	var out []*spec.Object
	type source struct{ kind, name string }
	keys := map[source]map[string]bool{}
	for _, o := range s.list(spec.KindInstance) {
		in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if err != nil || in.Spec.Node != name || pin != "" && (in.Spec.Template.WorkspaceKey() != pin || in.Status.Phase == spec.PhaseLost) {
			continue
		}
		if !s.tenants.assignment(in) {
			continue
		}
		// The agent needs finished attempts to retain the shared directory
		// between jobs. They don't grant access to any source keys.
		current := *o
		current.History = nil
		out = append(out, &current)
		if in.Spec.Desired != spec.DesiredRun || finished(&in.Status) {
			continue
		}
		for _, ref := range in.Spec.Template.Refs() {
			kind, n, key, ok := spec.SourceOf(ref)
			if !ok || (kind == spec.KindSecret && n == CASecret) {
				continue
			}
			src := source{kind, n}
			if keys[src] == nil {
				keys[src] = map[string]bool{}
			}
			keys[src][key] = true
		}
	}
	for src, want := range keys {
		o := s.store.Get(src.kind, src.name)
		if o == nil {
			continue
		}
		if src.kind == spec.KindSecret {
			var err error
			o, err = s.openSecret(o, true)
			if err != nil {
				continue
			}
		}
		var data spec.ConfigSpec
		if json.Unmarshal(o.Spec, &data) != nil {
			continue
		}
		for k := range data.Data {
			if !want[k] {
				delete(data.Data, k)
			}
		}
		if len(data.Data) == 0 {
			continue
		}
		out = append(out, (&spec.Config{Meta: spec.Meta{Kind: o.Kind, Name: o.Name, UID: o.UID, Version: o.Version}, Spec: data}).Object())
	}
	return out
}

// CallbackToken is only accepted by the named node's agent handler.
func CallbackToken(token, name string) string { return callbackToken(tokenHash(token), name) }
func callbackToken(hash, name string) string {
	mac := hmac.New(sha256.New, []byte(hash))
	mac.Write([]byte("nothing callback\x00" + name))
	return "callback-v1." + hex.EncodeToString(mac.Sum(nil))
}

// Always derive on TLS, even for a node absent from this server's config:
// removal or a rolling config change can leave its address in the store.
func (s *Server) callback(req *http.Request, name string) (*http.Response, error) {
	token := s.cfg.Token
	if s.cfg.Scheme == "https" {
		if worker, ok := s.placement(name); ok {
			if worker.Address != req.URL.Host {
				return nil, errors.New("worker address changed")
			}
			active := s.activeWorkers()[name]
			if !active.validAt(time.Now()) {
				return nil, errors.New("worker credential unavailable")
			}
			token = callbackToken(active.TokenSHA256, name)
		} else {
			token = CallbackToken(token, name)
		}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := *s.cfg.HTTP
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return client.Do(req)
}
