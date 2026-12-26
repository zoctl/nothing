package server

import (
	"crypto/tls"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
)

func TestWorkerNetwork(t *testing.T) {
	const ip = "10.1.0.21"
	network := &WorkerNetwork{CIDR: netip.MustParsePrefix("10.1.0.0/24"), Port: 4650, Template: Worker{CPU: 1000, Memory: 512, Labels: map[string]string{"pool": "build"}, OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}}}
	token, line, err := EnrollmentCredential(ip, time.Hour, "")
	if err != nil {
		t.Fatal(err)
	}
	name := strings.Fields(line)[0]
	issue := func(address, pin string) (string, string) {
		t.Helper()
		key, record, err := EnrollmentCredential(address, time.Hour, pin)
		if err != nil {
			t.Fatal(err)
		}
		return key, record
	}
	next, other := issue(ip, "")
	outside, wrong := issue("10.2.0.21", "")
	_, pinned := issue(ip, "build/1")
	for i, bad := range []string{line + other, wrong, pinned, strings.Replace(line, tokenHash(token), tokenHash(outside), 1), strings.Replace(line, "-21-", "-22-", 1)} {
		if network.parse([]byte(bad), nil) != nil {
			t.Fatal("accepted invalid network record", i)
		}
	}
	dedicated := *network
	dedicated.Template.WorkspaceOnly = true
	if len(dedicated.parse([]byte(pinned), nil)) != 1 || dedicated.parse([]byte(strings.Replace(pinned, "build/1", "build/2", 1)), nil) != nil {
		t.Fatal("workspace identity not pinned")
	}
	peers := []string{"10.0.0.1:4650", "10.0.0.2:4650", "10.0.0.3:4650"}
	m := &mem{h: map[string]http.Handler{}}
	ss := map[string]*Server{}
	for _, id := range peers {
		dir := t.TempDir()
		file := dir + "/keys"
		replaceWorkerKeys(t, file, "")
		s, err := New(Config{ID: id, Peers: peers, Dir: dir, Token: tok, HTTP: &http.Client{Transport: m}, Scheme: "https", WorkerNetwork: network, WorkerKeysFile: file, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		ss[id] = s
		m.mu.Lock()
		h := s.Authenticated(s.Handler())
		m.h[id] = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Scheme == "https" {
				r.TLS = &tls.ConnectionState{}
			}
			h.ServeHTTP(w, r)
		})
		m.mu.Unlock()
	}
	s, f := leader(t, ss)
	for end := time.Now().Add(3 * time.Second); f.Raft().Leader() == "" && time.Now().Before(end); {
		time.Sleep(time.Millisecond * 10)
	}
	if s.AddServer(t.Context(), ip+":4650") == nil || s.AddServer(t.Context(), "server.example.com:4650") == nil {
		t.Fatal("accepted conflicting voter")
	}
	h := f.Authenticated(f.Handler())
	const base = "https://example.com/v1/"
	beat := func(key, name string, want int) {
		t.Helper()
		rec := serve(h, "POST", base+"nodes/"+name+"/heartbeat", key, node.Heartbeat{Status: spec.NodeStatus{CPU: 9999, IP: "10.0.0.3"}})
		if rec.Code != want {
			t.Fatalf("beat %d want %d", rec.Code, want)
		}
	}
	beat(token, name, 401)
	replaceWorkerKeys(t, f.cfg.WorkerKeysFile, line)
	beat(token, name, 401)
	install := func(record string) {
		for _, peer := range ss {
			replaceWorkerKeys(t, peer.cfg.WorkerKeysFile, record)
		}
	}
	install(line)
	if serve(h, "GET", base+"watch", token, nil).Code != 403 {
		t.Fatal("watch before heartbeat")
	}
	beat(token, name, 200)
	beat(token, "other", 403)
	if serve(h, "GET", base+"watch", token, nil).Code != 200 {
		t.Fatal("watch")
	}
	view := func() *ctrl.View { v, _ := ctrl.Load(s.store); s.controllerClock(v); s.workerGrants(v); return v }
	v := view()
	n := v.Nodes[name]
	if n == nil || !n.Status.Enrolled || n.Status.CPU != 1000 || n.Status.IP != ip || n.Labels["pool"] != "build" || !v.WorkerGrants[name].Confirmed {
		t.Fatal("untrusted placement or no confirmation")
	}
	queued := s.workerGuard(name, s.activeWorkers()[name])
	install("")
	beat(token, name, 401)
	if serve(h, "GET", base+"watch", token, nil).Code != 401 {
		t.Fatal("watch after revoke")
	}
	after := view()
	if grant, ok := after.WorkerGrants[name]; !ok || grant.Confirmed || queued() == nil {
		t.Fatal("lost reservation or accepted queued heartbeat")
	}
	install(other)
	replacement := strings.Fields(other)[0]
	beat(next, name, 403)
	if serve(h, "GET", base+"watch", next, nil).Code != 403 {
		t.Fatal("replacement could watch before registration")
	}
	beat(next, replacement, 200)
	if view().WorkerGrants[name].Confirmed || !view().WorkerGrants[replacement].Confirmed {
		t.Fatal("replacement inherited identity")
	}
	req, _ := http.NewRequest("GET", "https://"+ip+":4650/v1/agent/top", nil)
	if _, err := s.callback(req, name); err == nil || req.Header.Get("Authorization") != "" {
		t.Fatal("callback after revocation")
	}
}
