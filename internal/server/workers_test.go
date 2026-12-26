package server

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
)

func TestStaticWorkers(t *testing.T)     { testWorkers(t, false) }
func TestWorkerKeyRotation(t *testing.T) { testWorkers(t, true) }

func testWorkers(t *testing.T, rotate bool) {
	a, b := workerPrefix+strings.Repeat("a", 64), workerPrefix+strings.Repeat("b", 64)
	ws := Workers{}
	for name, token := range map[string]string{"alice": a, "bob": b} {
		ip := "10.0.0.21"
		if name == "bob" {
			ip = "10.0.0.22"
		}
		ws[name] = Worker{TokenSHA256: tokenHash(token), Address: ip + ":4650", IP: ip, Labels: map[string]string{"pool": name}, OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}, CPU: 1000, Memory: 512, Disk: 4096, IOPS: 120}
	}
	if rotate {
		for name, worker := range ws {
			worker.TokenSHA256 = ""
			ws[name] = worker
		}
	}
	peers := []string{"s1:4650", "s2:4650", "s3:4650"}
	m := &mem{h: map[string]http.Handler{}}
	ss := map[string]*Server{}
	for _, id := range peers {
		cfg := Config{ID: id, Peers: peers, Dir: t.TempDir(), Token: tok, HTTP: &http.Client{Transport: m}, Scheme: "https", Workers: ws, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond}
		if rotate {
			cfg.Audit = true
			cfg.WorkerKeysFile = cfg.Dir + "/keys"
			replaceWorkerKeys(t, cfg.WorkerKeysFile, "")
		}
		s, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		ss[id] = s
		h := s.WithWorkers(Auth(tok, s.Handler()))
		m.mu.Lock()
		m.h[id] = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Scheme == "https" {
				r.TLS = &tls.ConnectionState{}
			}
			h.ServeHTTP(w, r)
		})
		m.mu.Unlock()
	}
	s, f := leader(t, ss)
	deadline := time.Now().Add(5 * time.Second)
	for f.Raft().Leader() == "" && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// Start at a follower. Both hops must enforce scope, including on watch.
	h := f.WithWorkers(Auth(tok, f.Handler()))
	request := func(token, method, path string, body any, want int) *httptest.ResponseRecorder {
		t.Helper()
		data, _ := json.Marshal(body)
		r := httptest.NewRequest(method, "https://example.com"+path, bytes.NewReader(data))
		r.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != want {
			t.Fatalf("%s %s: got %d, want %d", method, path, rec.Code, want)
		}
		return rec
	}
	if rotate {
		request(a, "GET", "/v1/watch", nil, 401)
		// A follower cannot authorize a key the leader doesn't know.
		replaceWorkerKeys(t, f.cfg.WorkerKeysFile, workerLines(a, b))
		request(a, "GET", "/v1/watch", nil, 401)
		for _, peer := range ss {
			replaceWorkerKeys(t, peer.cfg.WorkerKeysFile, workerLines(a, b))
		}
	}
	for _, path := range []string{"/v1/watch/../status", "/v1/objects/Secret/db?reveal=1", "/v1/status", "/v1/metrics", "/v1/targets", "/v1/agent/top", "/v1/top", "/v1/instances/x/logs"} {
		request(a, "GET", path, nil, 403)
	}
	for _, path := range []string{"/v1/nodes/bob/heartbeat", "/v1/nodes/bob/status", "/v1/nodes/alice/spec", "/v1/nodes/alice/gc", "/v1/agent/gc", "/v1/watch", "/v1/apply", "/v1/workflows/w/run", "/v1/certificates", "/v1/raft/join", "/v1/raft/vote", "/v1/kv", "/v1/kv/keepalive"} {
		request(a, "POST", path, nil, 403)
	}
	for _, bad := range []string{workerPrefix + strings.Repeat("0", 64), tokenHash(a), CallbackToken(a, "alice")} {
		request(bad, "GET", "/v1/watch?kinds=Secret", nil, 401)
	}
	plain := httptest.NewRequest("GET", "/v1/watch", nil)
	plain.Header.Set("Authorization", "Bearer "+a)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, plain)
	if rec.Code != 401 {
		t.Fatal("accepted worker without TLS")
	}
	if err := s.AddServer(t.Context(), ws["alice"].Address); err == nil {
		t.Fatal("worker joined Raft")
	}
	hb := node.Heartbeat{Labels: map[string]string{"pool": "bob", "name": "bob"}, Status: spec.NodeStatus{Address: peers[0], IP: "10.0.0.22", OS: "darwin", Arch: "amd64", CPU: 9999, Memory: 9999, Runtimes: []string{"containerd"}, Volumes: map[string]string{"db": "/tmp"}}}
	hb.Status.Version, hb.Status.SupervisorVersion, hb.Status.InstalledVersion = "v2", "v1", "v2"
	hb.Status.IdleUpgrade = spec.UpgradeAssignments
	hb.Status.Disk, hb.Status.IOPS = 9999, 9999
	hb.Status.Pressure = map[string]string{"cpuPressure": "clear"}
	request(a, "POST", "/v1/nodes/alice/heartbeat", hb, 200)
	if rotate {
		request(a, "GET", "/v1/audit", nil, 403)
		found := false
		for _, e := range s.Store().Audit().Records {
			if e.Object == "Node/alice" && e.Action == "create" && e.Actor == "worker/alice" {
				found = true
			}
		}
		if !found {
			t.Fatal("missing authenticated worker audit")
		}
	}
	request(a, "GET", "/v1/upgrade/status", nil, 403)
	checkUpgradeBeat(t, f, "alice", true)
	if rotate {
		replaceWorkerKeys(t, s.cfg.WorkerKeysFile, workerLines("replacement", b))
		checkUpgradeBeat(t, s, "alice", false)
		replaceWorkerKeys(t, s.cfg.WorkerKeysFile, workerLines(a, b))
	}
	checkIdle := func(want bool) {
		t.Helper()
		resp := request(a, "POST", "/v1/nodes/alice/heartbeat?idle=1", hb, 200)
		var answer struct {
			Idle  *bool
			Index uint64
		}
		if json.Unmarshal(resp.Body.Bytes(), &answer) != nil || answer.Idle == nil || *answer.Idle != want || answer.Index == 0 {
			t.Fatalf("want idle %t: %s", want, resp.Body)
		}
	}
	checkIdle(true)
	request(a, "POST", "/v1/nodes/bob/heartbeat?idle=1", hb, 403)
	request(b, "POST", "/v1/nodes/bob/heartbeat", hb, 200)
	n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.store.Get(spec.KindNode, "alice"))
	if err != nil || !n.Status.Ready || n.Status.Address != ws["alice"].Address || n.Status.IP != ws["alice"].IP || n.Status.OS != "linux" || n.Status.Arch != "arm64" || n.Status.CPU != 1000 || n.Status.Memory != 512 || len(n.Status.Volumes) != 0 || !n.Status.Has("exec") || n.Status.Has("containerd") || len(n.Labels) != 1 || n.Labels["pool"] != "alice" {
		t.Fatal("heartbeat changed trusted placement")
	}
	if n.Status.Disk != 4096 || n.Status.IOPS != 120 {
		t.Fatal("worker changed storage offers")
	}
	if len(n.Status.Pressure) != 0 {
		t.Fatal("worker controlled placement through pressure")
	}
	if n.Status.Version != "v2" || n.Status.SupervisorVersion != "v1" || n.Status.InstalledVersion != "v2" || n.Status.IdleUpgrade != spec.UpgradeAssignments {
		t.Fatalf("worker lost versions: %+v", n.Status)
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Config\nname: app\nspec: {data: {level: private-history}}\n"))
	results(t, call(t, s, "POST", "/v1/apply", tok, `
kind: Secret
name: db
spec: {data: {user: allowed, password: private-key}}
---
kind: Secret
name: cluster-ca
spec: {data: {key: private-ca}}
---
kind: Secret
name: other
spec: {data: {k: private-other}}
---
kind: Config
name: app
labels: {test: private-label}
spec: {data: {level: info, extra: private-extra}}
---
kind: Job
name: one
spec:
  placement: {nodes: {pool: alice}}
  run: {exec: sleep 60}
  sidecars: [{name: helper, exec: sleep 60, env: {USER: "${secret.db.user}"}}]
  files: [{path: local/app, content: "${config.app.level} $${secret.other.k} ${secret.cluster-ca.key}"}]
---
kind: Job
name: two
spec:
  placement: {nodes: {pool: bob}}
  run: {exec: sleep 60}
  env: {PASSWORD: "${secret.db.password}"}
`))
	instances := map[string]*spec.Object{}
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && len(instances) < 2; {
		for _, o := range s.list(spec.KindInstance) {
			instances[o.Owner] = o
		}
		if len(instances) < 2 {
			time.Sleep(10 * time.Millisecond)
		}
	}
	checkIdle(false)
	one, two := instances["Job/one"], instances["Job/two"]
	if one == nil || two == nil {
		t.Fatal("jobs not placed")
	}
	watch := func(index uint64) node.Watch {
		t.Helper()
		rec := request(a, "GET", fmt.Sprintf("/v1/watch?kinds=Node,Secret,Config,Instance,Route&index=%d&wait=1ms&unchanged=1&delta=1&reveal=1", index), nil, 200)
		var w node.Watch
		if json.Unmarshal(rec.Body.Bytes(), &w) != nil || w.Delta || len(w.Live) != 0 || strings.Contains(rec.Body.String(), "private-") || strings.Contains(rec.Body.String(), two.Name) {
			t.Fatal("watch escaped projection")
		}
		return w
	}
	first := watch(0)
	if len(first.Objects) != 3 || first.Objects[0].Name != one.Name {
		t.Fatal("missing assignment or sources")
	}
	values := map[string]spec.StringMap{}
	for _, o := range first.Objects[1:] {
		var v spec.ConfigSpec
		if json.Unmarshal(o.Spec, &v) != nil || len(v.Data) != 1 || len(o.History) != 0 {
			t.Fatal("bad projection")
		}
		values[o.Ref()] = v.Data
	}
	if values["Secret/db"]["user"] != "allowed" || values["Config/app"]["level"] != "info" {
		t.Fatal("missing referenced keys")
	}
	if !watch(first.Index).Unchanged {
		t.Fatal("unchanged watch sent objects")
	}
	if rec := request(b, "GET", "/v1/watch?kinds=Secret", nil, 200); !strings.Contains(rec.Body.String(), "private-key") || strings.Contains(rec.Body.String(), "allowed") {
		t.Fatal("wrong second worker projection")
	}
	status := func(updates ...node.StatusUpdate) int {
		var out struct{ Written int }
		rec := request(a, "POST", "/v1/nodes/alice/status", updates, 200)
		if json.Unmarshal(rec.Body.Bytes(), &out) != nil {
			t.Fatal("bad status response")
		}
		return out.Written
	}
	running := spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}
	if status(node.StatusUpdate{Name: two.Name, UID: two.UID, Status: running}, node.StatusUpdate{Name: one.Name, UID: one.UID + 1, Status: running}) != 0 {
		t.Fatal("wrote another or stale instance")
	}
	live := node.StatusUpdate{Name: one.Name, UID: one.UID, Status: running}
	if status(live) != 1 {
		t.Fatal("could not report own status")
	}
	// A TLS callback must never carry the caller's token, even if a server
	// has already removed the enrollment but the node is still in its store.
	seen := map[string]bool{}
	m.mu.Lock()
	for name, token := range map[string]string{"alice": a, "bob": b} {
		m.h[ws[name].Address] = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+CallbackToken(token, name) {
				t.Error("wrong callback credential")
			}
			m.mu.Lock()
			seen[r.URL.Path] = true
			m.mu.Unlock()
			fmt.Fprint(w, "{}")
		})
	}
	m.mu.Unlock()
	for _, op := range []struct{ method, path string }{{"GET", "/v1/top"}, {"GET", "/v1/instances/" + one.Name + "/logs"}, {"POST", "/v1/nodes/alice/gc"}} {
		if rec := call(t, s, op.method, op.path, tok, nil); rec.Code != 200 {
			t.Fatal("callback failed", op.path)
		}
	}
	if len(seen) != 3 {
		t.Fatal("missing callbacks")
	}
	if rotate {
		testWorkerRevocation(t, s, f, m, a, b, watch(0).Index)
	}
	if status(node.StatusUpdate{Name: one.Name, UID: one.UID, Status: spec.InstanceStatus{Phase: spec.PhaseSucceeded}}) != 1 || status(live) != 0 {
		t.Fatal("terminal status not protected")
	}
	if w := watch(first.Index); len(w.Objects) != 1 || w.Objects[0].Name != one.Name {
		t.Fatal("finished assignment retained credentials")
	}
	if rec := request(tok, "GET", "/v1/objects/Secret/db?reveal=1", nil, 200); !strings.Contains(rec.Body.String(), "private-key") {
		t.Fatal("admin lost secret access")
	}
}
