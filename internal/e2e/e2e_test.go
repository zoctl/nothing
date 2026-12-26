// Package e2e runs whole clusters in one process: servers and node agents
// talk over an in-memory HTTP transport, so no test opens a listener, and
// instances run as real processes through the exec runtime.
package e2e

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/cloud"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/ingress"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// memNet routes requests by host to handlers; a host that's down refuses,
// and cutting a host breaks the requests it's still answering, as a dead
// machine's connections would.
type memNet struct {
	mu       sync.Mutex
	handlers map[string]http.Handler
	down     map[string]bool
	live     map[string]context.Context
	kill     map[string]context.CancelFunc
}

func (m *memNet) RoundTrip(req *http.Request) (*http.Response, error) {
	host := req.URL.Host
	m.mu.Lock()
	h := m.handlers[host]
	down := m.down[host]
	if m.live[host] == nil {
		m.live[host], m.kill[host] = context.WithCancel(context.Background())
	}
	live := m.live[host]
	m.mu.Unlock()
	if h == nil || down {
		return nil, fmt.Errorf("dial %s: connection refused", host)
	}
	if req.Body != nil {
		b, _ := io.ReadAll(req.Body)
		req.Body = io.NopCloser(bytes.NewReader(b))
	}
	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()
	stop := context.AfterFunc(live, cancel)
	defer stop()
	rec := httptest.NewRecorder()
	cloned := req.Clone(ctx)
	if cloned.URL.Scheme == "https" {
		cloned.TLS = &tls.ConnectionState{}
	}
	h.ServeHTTP(rec, cloned)
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	if live.Err() != nil {
		return nil, fmt.Errorf("read %s: connection reset", host)
	}
	resp := rec.Result()
	resp.Request = req
	return resp, nil
}

func (m *memNet) set(host string, h http.Handler) {
	m.mu.Lock()
	m.handlers[host] = h
	m.mu.Unlock()
}

func (m *memNet) cut(host string, down bool) {
	m.mu.Lock()
	m.down[host] = down
	if down && m.kill[host] != nil {
		m.kill[host]()
		m.live[host], m.kill[host] = nil, nil
	}
	m.mu.Unlock()
}

const token = "test-token"

type agentRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	router *ingress.Router
	zone   *dns.Zone
}

type cluster struct {
	t       *testing.T
	net     *memNet
	hc      *http.Client
	peers   []string
	servers map[string]*server.Server
	agents  map[string]*agentRun
	dir     string
	api     *api.Client
	groups  func(*spec.PoolSpec, map[string]string) (cloud.Group, error)
	said    func(line string) // every server's log lines, when set

	reportSecretVersions bool
	scheme               string
}

func newCluster(t *testing.T, nServers int, nodes ...string) *cluster {
	return newClusterWith(t, nil, nServers, nodes...)
}

// newClusterWith lets setup change the cluster before its servers start.
func newClusterWith(t *testing.T, setup func(*cluster), nServers int, nodes ...string) *cluster {
	m := &memNet{handlers: map[string]http.Handler{}, down: map[string]bool{},
		live: map[string]context.Context{}, kill: map[string]context.CancelFunc{}}
	c := &cluster{t: t, net: m, hc: &http.Client{Transport: m}, servers: map[string]*server.Server{},
		agents: map[string]*agentRun{}, dir: t.TempDir()}
	if setup != nil {
		setup(c)
	}
	for i := 1; i <= nServers; i++ {
		c.peers = append(c.peers, fmt.Sprintf("s%d:4650", i))
	}
	for _, p := range c.peers {
		c.startServer(p)
	}
	c.api = &api.Client{Addrs: c.addrs(), HTTP: c.hc, Token: token}
	for _, n := range nodes {
		c.startNode(n, nil)
	}
	t.Cleanup(c.close)
	c.eventually("a leader", 10*time.Second, func() error {
		if c.leader() == "" {
			return errors.New("no leader")
		}
		return nil
	})
	return c
}

func (c *cluster) addrs() []string {
	var out []string
	for _, p := range c.peers {
		out = append(out, cmp.Or(c.scheme, "http")+"://"+p)
	}
	return out
}

func (c *cluster) startServer(id string) { c.startServerWith(id, c.peers, 0) }

func (c *cluster) startServerWith(id string, peers []string, serverGC time.Duration) {
	s, err := server.New(server.Config{
		ID: id, Peers: peers, Scheme: c.scheme, ServerGC: serverGC, Dir: filepath.Join(c.dir, id), Token: token, HTTP: c.hc,
		HeartbeatTTL: 1500 * time.Millisecond, GCAge: time.Hour, Tick: 200 * time.Millisecond,
		RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond,
		PoolEvery: 100 * time.Millisecond, Groups: c.groups,
		Logf: func(f string, a ...any) {
			c.t.Logf(id+": "+f, a...)
			if c.said != nil {
				c.said(id + ": " + fmt.Sprintf(f, a...))
			}
		},
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.net.set(id, server.Auth(token, s.Handler()))
	c.net.cut(id, false)
	c.servers[id] = s
}

func (c *cluster) stopServer(id string) {
	c.net.cut(id, true)
	c.servers[id].Close()
	delete(c.servers, id)
}

func (c *cluster) startNode(name string, labels map[string]string) {
	if labels == nil {
		labels = map[string]string{"zone": name}
	}
	run := &agentRun{done: make(chan struct{}), router: ingress.New(ingress.Config{Node: name, Transport: c.net}), zone: dns.New("", 0)}
	a := node.New(node.Config{
		Name: name, IP: "127.0.0." + strings.TrimPrefix(name, "n"), Address: name + ":4650", Labels: labels,
		Volumes: map[string]string{"data": filepath.Join(c.dir, name+"-data")}, Version: "test",
		DataDir: filepath.Join(c.dir, name), API: &api.Client{Addrs: c.addrs(), HTTP: c.hc, Token: token},
		Runtimes: []node.Runtime{node.ExecRuntime()}, Zone: run.zone, OnSync: run.router.Update,
		CanaryReports:        run.router.CanaryReports,
		ReportSecretVersions: c.reportSecretVersions,
		HeartbeatEvery:       200 * time.Millisecond,
		Check:                func(context.Context, *spec.Probe, string, int) error { return nil },
		Logf:                 func(f string, a ...any) { c.t.Logf(name+": "+f, a...) },
	})
	callback := token
	if c.scheme == "https" {
		callback = server.CallbackToken(token, name)
	}
	c.net.set(name+":4650", server.Auth(callback, a.Handler()))
	c.net.cut(name+":4650", false)
	ctx, cancel := context.WithCancel(context.Background())
	run.cancel = cancel
	go func() { a.Run(ctx); close(run.done) }()
	c.agents[name] = run
}

func (c *cluster) stopNode(name string) {
	c.net.cut(name+":4650", true)
	c.agents[name].cancel()
	<-c.agents[name].done
	delete(c.agents, name)
}

func (c *cluster) close() {
	for n := range c.agents {
		c.stopNode(n)
	}
	for id := range c.servers {
		c.servers[id].Close()
	}
}

func (c *cluster) leader() string {
	for id, s := range c.servers {
		if s.Raft().Ready() {
			return id
		}
	}
	return ""
}

func (c *cluster) eventually(what string, timeout time.Duration, f func() error) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	var err error
	for time.Now().Before(deadline) {
		if err = f(); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("%s: %v", what, err)
}

func (c *cluster) do(method, path string, in, out any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return c.api.Do(ctx, method, path, in, out)
}

func (c *cluster) apply(yaml string) []server.ApplyResult {
	c.t.Helper()
	objs, err := spec.ParseYAML([]byte(yaml))
	if err != nil {
		c.t.Fatal(err)
	}
	var rs []server.ApplyResult
	c.eventually("apply", 10*time.Second, func() error { return c.do(http.MethodPost, "/v1/apply", objs, &rs) })
	return rs
}

func (c *cluster) instances(owner string) []*spec.Instance {
	var objs []*spec.Object
	if err := c.do(http.MethodGet, "/v1/objects/Instance", nil, &objs); err != nil {
		return nil
	}
	var out []*spec.Instance
	for _, o := range objs {
		if o.Owner != owner {
			continue
		}
		in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if err == nil {
			out = append(out, in)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func summary(ins []*spec.Instance) string {
	var s []string
	for _, in := range ins {
		s = append(s, fmt.Sprintf("%s@%s g%d %s/%s ready=%v %s", in.Name, in.Spec.Node, in.Spec.Generation, in.Spec.Desired, in.Status.Phase, in.Status.Ready, in.Status.Message))
	}
	return strings.Join(s, "; ")
}

// ready waits for want ready, running instances of owner at generation gen.
func (c *cluster) ready(owner string, gen uint64, want int, timeout time.Duration) []*spec.Instance {
	c.t.Helper()
	var live []*spec.Instance
	c.eventually(owner+" ready", timeout, func() error {
		live = nil
		all := c.instances(owner)
		for _, in := range all {
			if in.Spec.Desired == spec.DesiredRun && in.Status.Phase == spec.PhaseRunning && in.Status.Ready && in.Spec.Generation == gen {
				live = append(live, in)
			}
		}
		if len(live) != want {
			return fmt.Errorf("%d ready at generation %d, want %d: %s", len(live), gen, want, summary(all))
		}
		return nil
	})
	return live
}

func (c *cluster) logs(instance string) string {
	var buf bytes.Buffer
	if err := c.do(http.MethodGet, "/v1/instances/"+instance+"/logs", nil, &buf); err != nil {
		return err.Error()
	}
	return buf.String()
}

func TestSecretRotation(t *testing.T) {
	c := newClusterWith(t, func(c *cluster) { c.reportSecretVersions = true; c.scheme = "https" }, 1, "n1")
	const first = `kind: Secret
name: db
spec: {data: {used: one, other: old}}
`
	c.apply(first + `---
kind: Service
name: consumer
spec:
  run: {exec: 'sleep 60', env: {INPUT: '${secret.db.used}'}}
  sidecars: [{name: peer, exec: 'sleep 60', env: {INPUT: '${secret.db.other}'}}]
`)
	c.ready("Service/consumer", 1, 1, 10*time.Second)
	var initial uint64
	check := func(changed bool) {
		t.Helper()
		c.eventually("task launch versions", 10*time.Second, func() error {
			data, err := diagnostic.Read(t.Context(), c.api, "rotation", spec.KindSecret, "db")
			if err != nil {
				return err
			}
			r := data.(diagnostic.Rotation)
			if len(r.Consumers) != 2 || r.Consumers[0].Task != "main" || r.Consumers[1].Task != "peer" || r.Consumers[1].Launch != r.Version {
				return errors.New("waiting for sidecar launch")
			}
			if !changed {
				if r.Consumers[0].Launch != r.Version {
					return errors.New("waiting for main launch")
				}
				initial = r.Version
			} else if r.Version <= initial || r.Consumers[0].Launch != initial {
				return errors.New("main must keep its original launch version")
			}
			pin := api.SecretRevision{Name: "db", Version: r.Version}
			grant, err := server.ObserverToken(token, "ops", time.Minute, pin.Read())
			if err != nil {
				return err
			}
			client := &api.Client{Addrs: c.addrs(), HTTP: c.hc, Token: grant}
			var got api.RotationResult
			if _, err := client.Get(t.Context(), "/v1/"+pin.Read(), &got); err != nil {
				return err
			}
			want := api.RotationResult{SecretRevision: pin, Current: 2}
			if changed {
				want.Current, want.Earlier = 1, 1
			}
			if got != want {
				return fmt.Errorf("rotation counts: got %+v want %+v", got, want)
			}
			return nil
		})
	}
	check(false)
	// Only the sidecar expands the changed key.
	c.apply(strings.Replace(first, "other: old", "other: new", 1))
	check(true)
}

const web = `
kind: Secret
name: web
spec:
  data: {greeting: hello}
---
kind: Service
name: web
spec:
  replicas: 2
  placement: {spread: node}
  rollout: {surge: 1, unavailable: 1, minReady: 200ms}
  ports: [http]
  run:
    exec: sh -c 'echo started $PORT_HTTP $GREETING $(cat version); exec sleep 600'
    env: {GREETING: "${secret.web.greeting}"}
  files: [{path: version, content: "VERSION"}]
  stop: {timeout: 2s}
---
kind: Route
name: web
spec: {host: web.example.com, service: web}
`

func TestCluster(t *testing.T) {
	c := newCluster(t, 3, "n1", "n2", "n3")
	c.eventually("nodes", 10*time.Second, func() error {
		var ns []*spec.Object
		if err := c.do(http.MethodGet, "/v1/objects/nodes", nil, &ns); err != nil {
			return err
		}
		if len(ns) != 3 {
			return fmt.Errorf("%d nodes", len(ns))
		}
		return nil
	})

	rs := c.apply(web)
	if len(rs) != 3 || rs[1].Ref != "Service/web" || rs[1].Action != "created" {
		t.Fatalf("apply: %+v", rs)
	}
	if rs := c.apply(web); rs[0].Action != "unchanged" || rs[1].Action != "unchanged" {
		t.Fatalf("apply again: %+v", rs)
	}
	live := c.ready("Service/web", 1, 2, 15*time.Second)
	if live[0].Spec.Node == live[1].Spec.Node {
		t.Fatal("spread ignored")
	}
	c.eventually("log", 5*time.Second, func() error {
		want := fmt.Sprintf("started %d hello VERSION", live[0].Spec.Ports["http"])
		if got := c.logs(live[0].Name); !strings.Contains(got, want) {
			return fmt.Errorf("log %q, want %q", got, want)
		}
		return nil
	})

	// top asks every node, and finds each instance's processes on its own.
	var tops []server.TopNode
	if err := c.do(http.MethodGet, "/v1/top", nil, &tops); err != nil {
		t.Fatal(err)
	}
	if len(tops) != 3 {
		t.Fatalf("top: %+v", tops)
	}
	for _, tn := range tops {
		if tn.Usage == nil || tn.Usage.CPUs == 0 {
			t.Fatalf("top %s: %+v", tn.Node, tn)
		}
		// A sandboxed Mac may not run ps: no processes to look at.
		seen := tn.Usage.Procs > 0 || runtime.GOOS != "darwin"
		for _, in := range live {
			found := false
			for _, iu := range tn.Usage.Instances {
				if iu.Name == in.Name && iu.UID == in.UID {
					found = true
					if seen && (iu.Procs == 0 || iu.Memory == 0) {
						t.Errorf("top %s: %s uses nothing: %+v", tn.Node, in.Name, iu)
					}
				}
			}
			if found != (in.Spec.Node == tn.Node) {
				t.Errorf("top %s: %s found=%v, but it runs on %s: %+v", tn.Node, in.Name, found, in.Spec.Node, tn.Usage.Instances)
			}
		}
	}

	// A node's gc goes through any server to its agent; a running
	// service's files and image aren't for it.
	var gc node.GCReport
	if err := c.do(http.MethodPost, "/v1/nodes/"+live[0].Spec.Node+"/gc?dry=1&older=0s", nil, &gc); err != nil {
		t.Fatal(err)
	}
	if !gc.Dry || slices.Contains(gc.Instances, live[0].Name) {
		t.Fatalf("gc: %+v", gc)
	}
	if err := c.do(http.MethodPost, "/v1/nodes/nope/gc", nil, nil); err == nil || !strings.Contains(err.Error(), "no node") {
		t.Fatalf("gc of no node: %v", err)
	}

	// Every agent's DNS and ingress know the service.
	for name, a := range c.agents {
		c.eventually(name+" dns", 5*time.Second, func() error {
			q := []byte{0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 3, 'w', 'e', 'b', 7, 'n', 'o', 't', 'h', 'i', 'n', 'g', 0, 0, 1, 0, 1}
			if out := a.zone.Handle(q, true); len(out) < 12 || out[7] != 2 {
				return errors.New("no two A records for web.nothing")
			}
			return nil
		})
		rec := httptest.NewRecorder()
		a.router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://nope.example.com/", nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("unknown host: %d", rec.Code)
		}
	}

	// Secrets rest sealed, show only when revealed, and need the token.
	for _, s := range c.servers {
		if snap, _ := s.Store().Snapshot(); bytes.Contains(snap, []byte("hello")) {
			t.Fatal("secret stored in the clear")
		}
	}
	var sec spec.Object
	if err := c.do(http.MethodGet, "/v1/objects/Secret/web", nil, &sec); err != nil || bytes.Contains(sec.Spec, []byte("hello")) {
		t.Fatalf("secret without reveal: %s %v", sec.Spec, err)
	}
	if err := c.do(http.MethodGet, "/v1/objects/Secret/web?reveal=1", nil, &sec); err != nil || !bytes.Contains(sec.Spec, []byte("hello")) {
		t.Fatalf("revealed secret: %s %v", sec.Spec, err)
	}
	bad := &api.Client{Addrs: []string{"http://s1:4650"}, HTTP: c.hc}
	if err := bad.Do(context.Background(), http.MethodGet, "/v1/objects/Secret/web", nil, nil); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("no token: %v", err)
	}

	// A changed secret restarts the instances that read it in their env.
	c.apply(strings.Replace(web, "greeting: hello", "greeting: again", 1))
	c.eventually("restart with the new secret", 10*time.Second, func() error {
		for _, in := range c.ready("Service/web", 1, 2, 10*time.Second) {
			if got := c.logs(in.Name); !strings.Contains(got, "again") {
				return fmt.Errorf("%s log %q", in.Name, got)
			}
		}
		return nil
	})

	// Jobs run to completion once.
	c.apply("kind: Job\nname: once\nspec:\n  run: {exec: sh -c 'echo done'}\n")
	c.eventually("job done", 10*time.Second, func() error {
		var o spec.Object
		if err := c.do(http.MethodGet, "/v1/objects/Job/once", nil, &o); err != nil {
			return err
		}
		j, _ := spec.Decode[spec.JobSpec, spec.JobStatus](&o)
		if j.Status.Phase != spec.JobSucceeded {
			return fmt.Errorf("job %+v: %s", j.Status, summary(c.instances("Job/once")))
		}
		return nil
	})

	// The leader goes; another takes over, and a rolling update finishes.
	old := c.leader()
	c.stopServer(old)
	c.eventually("new leader", 10*time.Second, func() error {
		if l := c.leader(); l == "" || l == old {
			return errors.New("no new leader")
		}
		return nil
	})
	c.apply(strings.Replace(web, `"VERSION"`, `"VERSION 2"`, 1))
	live = c.ready("Service/web", 2, 2, 20*time.Second)

	// A node that stops heartbeating is down and its instances move.
	victim := live[0].Spec.Node
	c.stopNode(victim)
	c.eventually("moved off "+victim, 20*time.Second, func() error {
		for _, in := range c.ready("Service/web", 2, 2, 20*time.Second) {
			if in.Spec.Node == victim {
				return fmt.Errorf("still on %s", victim)
			}
		}
		return nil
	})

	// Rolling back goes to generation 1's spec as generation 3.
	var rb server.ApplyResult
	if err := c.do(http.MethodPost, "/v1/objects/Service/web/rollback", nil, &rb); err != nil || rb.Generation != 3 {
		t.Fatalf("rollback: %+v %v", rb, err)
	}
	for _, in := range c.ready("Service/web", 3, 2, 20*time.Second) {
		c.eventually("version 1 again", 5*time.Second, func() error {
			if got := c.logs(in.Name); !strings.Contains(got, "VERSION\n") && !strings.HasSuffix(got, "VERSION") {
				return fmt.Errorf("%s log %q", in.Name, got)
			}
			return nil
		})
	}

	// Deleting the service stops and removes its instances.
	if err := c.do(http.MethodDelete, "/v1/objects/Service/web", nil, nil); err != nil {
		t.Fatal(err)
	}
	c.eventually("instances gone", 15*time.Second, func() error {
		if ins := c.instances("Service/web"); len(ins) > 0 {
			return fmt.Errorf("%s", summary(ins))
		}
		return nil
	})
}

func TestSchedule(t *testing.T) {
	c := newCluster(t, 1, "n1")
	c.apply(`
kind: Schedule
name: nightly
spec:
  cron: "0 3 * * *"
  job:
    run: {exec: sh -c 'echo $NOTHING_OWNER'}
`)
	var r map[string]string
	c.eventually("run now", 10*time.Second, func() error { return c.do(http.MethodPost, "/v1/schedules/nightly/run", nil, &r) })
	c.eventually("job done", 10*time.Second, func() error {
		var o spec.Object
		if err := c.do(http.MethodGet, "/v1/objects/Job/"+r["job"], nil, &o); err != nil {
			return err
		}
		j, _ := spec.Decode[spec.JobSpec, spec.JobStatus](&o)
		if j.Status.Phase != spec.JobSucceeded {
			return fmt.Errorf("job %s %+v", r["job"], j.Status)
		}
		if j.Labels["schedule"] != "nightly" {
			return fmt.Errorf("labels %v", j.Labels)
		}
		return nil
	})
	ins := c.instances("Job/" + r["job"])
	if len(ins) != 1 || !strings.Contains(c.logs(ins[0].Name), "Job/"+r["job"]) {
		t.Fatalf("%s: %q", summary(ins), c.logs(ins[0].Name))
	}
}

func TestDrainAndApplyErrors(t *testing.T) {
	c := newCluster(t, 1, "n1", "n2")
	c.apply("kind: Service\nname: s\nspec:\n  replicas: 2\n  run: {exec: sleep 600}\n  stop: {timeout: 1s}\n")
	c.ready("Service/s", 1, 2, 15*time.Second)
	if err := c.do(http.MethodPost, "/v1/nodes/n1/spec", spec.NodeSpec{Unschedulable: true, Drain: true}, nil); err != nil {
		t.Fatal(err)
	}
	c.eventually("off n1", 15*time.Second, func() error {
		live := c.ready("Service/s", 1, 2, 15*time.Second)
		for _, in := range live {
			if in.Spec.Node == "n1" {
				return errors.New("still on n1")
			}
		}
		return nil
	})

	// Bad YAML never reaches the store, and one bad object fails them all.
	bad := []map[string]any{
		{"kind": "Config", "name": "fine", "spec": map[string]any{"data": map[string]string{"a": "b"}}},
		{"kind": "Service", "name": "x", "spec": map[string]any{"replicas": -1, "run": map[string]string{"exec": "x"}}},
	}
	if err := c.do(http.MethodPost, "/v1/apply", bad, nil); err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("bad apply: %v", err)
	}
	if err := c.do(http.MethodGet, "/v1/objects/Config/fine", nil, nil); !api.IsNotFound(err) {
		t.Fatalf("half an apply landed: %v", err)
	}
	var objs []*spec.Object
	c.do(http.MethodGet, "/v1/objects/Service", nil, &objs)
	if len(objs) != 1 {
		t.Fatalf("%d services", len(objs))
	}
}

// TestServers grows the cluster by a server, takes one out by hand, and
// has the leader drop one that went silent.
func TestServers(t *testing.T) {
	c := newCluster(t, 3)
	for _, id := range c.peers {
		c.stopServer(id)
		c.startServerWith(id, c.peers, 2*time.Second)
	}
	c.apply("kind: Config\nname: a\nspec: {data: {k: v}}\n")

	// s4 starts outside the configuration and joins through the others.
	c.startServerWith("s4:4650", c.peers, 2*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c.servers["s4:4650"].Join(ctx, c.addrs())
	want := func(ids ...string) {
		t.Helper()
		slices.Sort(ids)
		c.eventually(fmt.Sprint("servers ", ids), 10*time.Second, func() error {
			for _, id := range ids {
				if got := c.servers[id].Raft().Peers(); !slices.Equal(got, ids) {
					return fmt.Errorf("%s has %v", id, got)
				}
			}
			return nil
		})
	}
	want("s1:4650", "s2:4650", "s3:4650", "s4:4650")
	c.eventually("s4 has the config", 5*time.Second, func() error {
		if c.servers["s4:4650"].Store().Get(spec.KindConfig, "a") == nil {
			return errors.New("not yet")
		}
		return nil
	})

	// nothing raft remove, through any server.
	c.api.Addrs = []string{"http://s4:4650"}
	if err := c.do(http.MethodPost, "/v1/raft/remove", map[string]string{"id": "s1:4650"}, nil); err != nil {
		t.Fatal(err)
	}
	want("s2:4650", "s3:4650", "s4:4650")
	c.stopServer("s1:4650")

	// s2 goes away for longer than ServerGC, but three is the floor:
	// it stays in until a fourth joins.
	c.stopServer("s2:4650")
	time.Sleep(3 * time.Second)
	if l := c.leader(); l == "" || len(c.servers[l].Raft().Peers()) != 3 {
		t.Fatalf("leader %q has peers %v", l, c.servers[l].Raft().Peers())
	}
	c.startServerWith("s5:4650", []string{"s2:4650", "s3:4650", "s4:4650"}, 2*time.Second)
	c.servers["s5:4650"].Join(ctx, []string{"http://s3:4650", "http://s4:4650"})
	// s2 can be gone by the next look: the leader drops it as soon as
	// s5 makes four.
	for _, id := range []string{"s3:4650", "s4:4650", "s5:4650"} {
		c.eventually(id+" has s5", 10*time.Second, func() error {
			if got := c.servers[id].Raft().Peers(); !slices.Contains(got, "s5:4650") {
				return fmt.Errorf("%v", got)
			}
			return nil
		})
	}
	c.eventually("s2 dropped", 10*time.Second, func() error {
		l := c.leader()
		if l == "" {
			return errors.New("no leader")
		}
		if got := c.servers[l].Raft().Peers(); slices.Contains(got, "s2:4650") {
			return fmt.Errorf("%s still has %v", l, got)
		}
		return nil
	})
	c.api.Addrs = []string{"http://s3:4650", "http://s4:4650", "http://s5:4650"}
	c.apply("kind: Config\nname: b\nspec: {data: {k: v}}\n")
}

// etcdCall posts body to path on h, the way Patroni's etcd3 client does.
func etcdCall(t *testing.T, h http.Handler, auth, path, body string) map[string]any {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s: %v: %s", path, err, rec.Body)
	}
	if rec.Code != 200 {
		out["status"] = rec.Code
	}
	return out
}

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// TestEtcd runs Patroni's side of a leader race through the gateway on
// two servers, a follower among them, then lets the winner's lease run
// out.
func TestEtcd(t *testing.T) {
	c := newCluster(t, 3)
	c.apply("kind: Secret\nname: etcd-users\nspec: {data: {patroni: pw}}\n")
	var leader, follower string
	for id := range c.servers {
		if id == c.leader() {
			leader = id
		} else {
			follower = id
		}
	}
	// Applying the users Secret needs a quorum, not this particular follower.
	c.eventually("follower has the etcd users", 5*time.Second, func() error {
		if code, _ := c.get(follower, "/v1/objects/Secret/etcd-users"); code != http.StatusOK {
			return fmt.Errorf("users lookup: HTTP %d", code)
		}
		return nil
	})
	cfg := server.EtcdConfig{Users: "etcd-users", Port: "2379"}
	gl, gf := c.servers[leader].EtcdHandler(cfg), c.servers[follower].EtcdHandler(cfg)

	if out := etcdCall(t, gf, "", "/v3/kv/range", `{"key":"`+b64("/x")+`"}`); out["error"] != "etcdserver: user name is empty" {
		t.Fatalf("no token: %v", out)
	}
	// Patroni lists the members before it authenticates, as etcd allows.
	if out := etcdCall(t, gf, "", "/v3/cluster/member/list", `{}`); len(out["members"].([]any)) != 3 {
		t.Fatalf("members without a token: %v", out)
	}
	if out := etcdCall(t, gf, "", "/v3/auth/authenticate", `{"name":"patroni","password":"nope"}`); out["status"] == nil {
		t.Fatalf("wrong password: %v", out)
	}
	var tok string
	c.eventually("a token", 5*time.Second, func() error {
		out := etcdCall(t, gf, "", "/v3/auth/authenticate", `{"name":"patroni","password":"pw"}`)
		if tok, _ = out["token"].(string); tok == "" {
			return fmt.Errorf("%v", out)
		}
		return nil
	})

	// Each member gets a lease and its member key; then both race for
	// the leader key, a follower first.
	lease := func(g http.Handler, ttl int) string {
		out := etcdCall(t, g, tok, "/v3/lease/grant", fmt.Sprintf(`{"TTL":%d}`, ttl))
		id, _ := out["ID"].(string)
		if id == "" {
			t.Fatalf("grant: %v", out)
		}
		return id
	}
	la, lb := lease(gf, 2), lease(gl, 30)
	etcdCall(t, gf, tok, "/v3/kv/put", `{"key":"`+b64("/service/pg/members/a")+`","value":"`+b64("{}")+`","lease":"`+la+`"}`)
	take := func(g http.Handler, name, lease string) bool {
		out := etcdCall(t, g, tok, "/v3/kv/txn", `{"compare":[{"key":"`+b64("/service/pg/leader")+`","target":"CREATE","create_revision":"0"}],
			"success":[{"request_put":{"key":"`+b64("/service/pg/leader")+`","value":"`+b64(name)+`","lease":"`+lease+`"}}]}`)
		if out["status"] != nil {
			t.Fatalf("txn: %v", out)
		}
		ok, _ := out["succeeded"].(bool)
		return ok
	}
	if !take(gf, "a", la) {
		t.Fatal("a didn't get the leader key")
	}
	if take(gl, "b", lb) {
		t.Fatal("b took a held leader key")
	}
	out := etcdCall(t, gf, tok, "/v3/kv/put", `{"key":"`+b64("/x")+`","value":"`+b64("y")+`","lease":"12345"}`)
	if out["error"] != "etcdserver: requested lease not found" {
		t.Fatalf("put on a missing lease: %v", out)
	}

	// The follower serves the cluster from its own copy once Raft got it
	// there, the way Patroni lists its prefix.
	var rev string
	c.eventually("follower has the keys", 5*time.Second, func() error {
		out := etcdCall(t, gf, tok, "/v3/kv/range", `{"key":"`+b64("/service/pg/")+`","range_end":"`+b64("/service/pg0")+`","serializable":true}`)
		if out["count"] != "2" {
			return fmt.Errorf("%v", out)
		}
		kvs := out["kvs"].([]any)
		if l := kvs[0].(map[string]any); l["key"] != b64("/service/pg/leader") || l["lease"] != la {
			return fmt.Errorf("leader key %v", l)
		}
		rev = out["header"].(map[string]any)["revision"].(string)
		return nil
	})
	if out := etcdCall(t, gl, tok, "/v3/cluster/member/list", `{}`); len(out["members"].([]any)) != 3 {
		t.Fatalf("members: %v", out)
	}

	// Watch from the revision after it, the range having had everything up
	// to it (a watch's start_revision is inclusive, and the leader put can
	// be the range's revision), while a's lease runs out (TTL 2s, never
	// kept alive) and b keeps its own and takes over.
	n, err := strconv.ParseInt(rev, 10, 64)
	if err != nil {
		t.Fatalf("revision %q: %v", rev, err)
	}
	rev = strconv.FormatInt(n+1, 10)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v3/watch",
		strings.NewReader(`{"create_request":{"key":"`+b64("/service/pg/")+`","range_end":"`+b64("/service/pg0")+`","start_revision":"`+rev+`"}}`))
	req.Header.Set("Authorization", tok)
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { gf.ServeHTTP(rec, req); close(done) }()

	c.eventually("a's lease expires", 10*time.Second, func() error {
		if out := etcdCall(t, gf, tok, "/v3/lease/keepalive", `{"ID":"`+lb+`"}`); out["result"].(map[string]any)["TTL"] != "30" {
			t.Fatalf("keepalive: %v", out)
		}
		if !take(gf, "b", lb) {
			return errors.New("leader key still held")
		}
		return nil
	})
	if out := etcdCall(t, gf, tok, "/v3/lease/keepalive", `{"ID":"`+la+`"}`); out["result"].(map[string]any)["TTL"] != nil {
		t.Fatalf("keepalive of an expired lease: %v", out)
	}
	time.Sleep(500 * time.Millisecond)
	cancel()
	<-done
	var seen []string
	dec := json.NewDecoder(rec.Body)
	for {
		var msg struct {
			Result struct {
				Created bool `json:"created"`
				Events  []struct {
					Type string `json:"type"`
					KV   struct {
						Key   []byte `json:"key"`
						Value []byte `json:"value"`
					} `json:"kv"`
				} `json:"events"`
			} `json:"result"`
		}
		if dec.Decode(&msg) != nil {
			break
		}
		for _, e := range msg.Result.Events {
			seen = append(seen, fmt.Sprintf("%s %s=%s", cmp.Or(e.Type, "PUT"), e.KV.Key, e.KV.Value))
		}
	}
	// The range had both puts: the watch sees only what came later.
	want := []string{
		"DELETE /service/pg/leader=",
		"DELETE /service/pg/members/a=",
		"PUT /service/pg/leader=b",
	}
	if !slices.Equal(seen, want) {
		t.Fatalf("watched:\n%s\nwant:\n%s", strings.Join(seen, "\n"), strings.Join(want, "\n"))
	}
}

// fakeGroup is a cloud group whose machines are nodes of the cluster.
type fakeGroup struct {
	mu      sync.Mutex
	size    int
	removed []string
	secret  string
	ended   func(id string) // the machine's agent stops
}

func (g *fakeGroup) Size(context.Context) (int, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.size, nil
}

func (g *fakeGroup) Resize(_ context.Context, n int) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.size = n
	return nil
}

func (g *fakeGroup) Remove(_ context.Context, id string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.removed = append(g.removed, id)
	g.size = max(g.size-1, 0)
	if g.ended != nil {
		g.ended(id)
	}
	return nil
}

// TestPool grows a pool for work that fits nowhere else, then shrinks it
// once the work is gone.
func TestPool(t *testing.T) {
	g := &fakeGroup{}
	c := newClusterWith(t, func(c *cluster) {
		c.groups = func(p *spec.PoolSpec, secret map[string]string) (cloud.Group, error) {
			g.mu.Lock()
			g.secret = secret["accessKeyId"]
			g.mu.Unlock()
			return g, nil
		}
	}, 1, "n1")
	c.apply(`kind: Secret
name: aws
spec: {data: {accessKeyId: AKID, secretAccessKey: s}}
---
kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 3
  cooldown: 1s
  idle: 1s
  drain: 2s
  aws: {region: us-east-1, group: workers, secret: aws}
---
kind: Service
name: burst
spec:
  placement: {nodes: {pool: cloud}}
  run: {exec: sleep, args: ["1000"]}
`)
	c.eventually("the pool grows", 5*time.Second, func() error {
		if n, _ := g.Size(context.Background()); n != 1 {
			return fmt.Errorf("size %d", n)
		}
		return nil
	})
	if g.secret != "AKID" {
		t.Fatalf("group made with %q", g.secret)
	}
	c.startNode("n7", map[string]string{"pool": "cloud", "instance": "i-07"})
	n7 := c.agents["n7"]
	g.mu.Lock()
	g.ended = func(string) {
		go func() { time.Sleep(300 * time.Millisecond); c.net.cut("n7:4650", true); n7.cancel() }()
	} // heartbeats a little longer
	g.mu.Unlock()
	c.eventually("burst runs on n7", 10*time.Second, func() error {
		ins := c.instances("Service/burst")
		for _, in := range ins {
			if in.Spec.Node == "n7" && in.Status.Phase == spec.PhaseRunning {
				return nil
			}
		}
		return fmt.Errorf("%d instances", len(ins))
	})
	if err := c.do(http.MethodDelete, "/v1/objects/Service/burst", nil, nil); err != nil {
		t.Fatal(err)
	}
	c.eventually("n7 goes", 20*time.Second, func() error {
		if c.servers[c.leader()].Store().Get(spec.KindNode, "n7") != nil {
			return errors.New("n7 still there")
		}
		return nil
	})
	c.eventually("the pool is empty", 5*time.Second, func() error {
		o := c.servers[c.leader()].Store().Get(spec.KindPool, "cloud")
		p, _ := spec.Decode[spec.PoolSpec, spec.PoolStatus](o)
		if n, _ := g.Size(context.Background()); n != 0 || p.Status.Desired != 0 {
			return fmt.Errorf("size %d, desired %d", n, p.Status.Desired)
		}
		return nil
	})
	g.mu.Lock()
	defer g.mu.Unlock()
	if !slices.Equal(g.removed, []string{"i-07"}) {
		t.Fatalf("removed %v", g.removed)
	}
}

// A server that leads and is stopped hands its place to another first:
// the cluster isn't left to find out by an election timeout, which is when
// every write and every agent's heartbeat waits.
func TestStoppedLeaderHandsOver(t *testing.T) {
	var mu sync.Mutex
	var took []string
	c := newClusterWith(t, func(c *cluster) {
		c.said = func(line string) {
			if strings.Contains(line, "takes over from") || strings.Contains(line, "hands over to") {
				mu.Lock()
				took = append(took, line)
				mu.Unlock()
			}
		}
	}, 3)
	c.apply("kind: Config\nname: a\nspec: {data: {k: v}}\n")
	old := c.leader()
	term := c.servers[old].Raft().Status().Term
	// As the agent stops one: Raft first, its listener still answering.
	c.servers[old].Close()
	c.net.cut(old, true)
	delete(c.servers, old)
	c.eventually("another leader", 5*time.Second, func() error {
		if c.leader() == "" {
			return errors.New("no leader")
		}
		return nil
	})
	mu.Lock()
	lines := strings.Join(took, "\n")
	mu.Unlock()
	next := c.leader()
	if !strings.Contains(lines, next+" takes over from "+old) || !strings.Contains(lines, old+" hands over to "+next) {
		t.Fatalf("%s leads after %s with no handoff:\n%s", next, old, lines)
	}
	if got := c.servers[next].Raft().Status().Term; got != term+1 {
		t.Fatalf("term %d after %d: more than the one election", got, term)
	}
	c.apply("kind: Config\nname: b\nspec: {data: {k: v}}\n")
}
