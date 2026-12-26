package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func checkUpgradeBeat(t *testing.T, s *Server, name string, fresh bool) {
	t.Helper()
	rec := call(t, s, "GET", "/v1/upgrade/status", tok, nil)
	var rows []api.UpgradeNode
	if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(rec.Body.Bytes(), &rows) != nil || len(rows) != 1 {
		t.Fatalf("upgrade status: %d, %d nodes", rec.Code, len(rows))
	}
	n := rows[0].Node
	if n == nil || n.Name != name || !n.Status.Ready || n.Status.Version != "v2" || rows[0].Fresh != fresh {
		t.Fatalf("expected ready %s, fresh=%t", name, fresh)
	}
}

func TestFleetHeartbeat(t *testing.T) {
	ss, _ := cluster(t, 3)
	s, _ := leader(t, ss)
	const hb = `{"status":{"runtimes":["exec"],"fleetOnly":true,"version":"v2","installedVersion":"v2","supervisorVersion":"v1","idleUpgrade":"check"}}`
	ask := func(target string) bool {
		t.Helper()
		rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat?idle=1&fleet="+target, tok, hb)
		var reply struct {
			Idle  bool
			Fleet string
			Index uint64
		}
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &reply) != nil || reply.Fleet != target || reply.Index == 0 {
			t.Fatal(rec.Code, rec.Body.String())
		}
		return reply.Idle
	}
	if ask("v2") {
		t.Fatal("no job")
	}
	const job = `kind: Job
name: patch
spec:
  every: true
  parallel: 1
  retries: 0
  deadline: 1m
  maintenance: {nodes: [n1], voters: 3, recovery: 1m, window: 1h, supervisorVersion: v2}
`
	results(t, call(t, s, "POST", "/v1/apply", tok, job))
	if ask("v3") {
		t.Fatal("wrong version")
	}
	deadline := time.Now().Add(4 * time.Second)
	for !ask("v2") {
		if time.Now().After(deadline) {
			t.Fatalf("never authorized: %s", s.store.Get(spec.KindJob, "patch").Status)
		}
		time.Sleep(60 * time.Millisecond)
	}
	if rec := call(t, s, "POST", "/v1/nodes/n1/spec", tok, `{"unschedulable":true}`); rec.Code != 200 || ask("v2") {
		t.Fatal("cordon", rec.Code)
	}
}

func TestUpgradeHeartbeat(t *testing.T) {
	ss, _ := cluster(t, 3)
	s, f := leader(t, ss)
	beat := func() {
		t.Helper()
		if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, `{"status":{"version":"v2","supervisorVersion":"v2","installedVersion":"v2"}}`); rec.Code != 200 {
			t.Fatal(rec.Code)
		}
	}
	beat()
	checkUpgradeBeat(t, s, "n1", true)
	checkUpgradeBeat(t, f, "n1", true)
	if rec := call(t, s, "POST", "/v1/nodes/n1/spec", tok, `{"unschedulable":true}`); rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	checkUpgradeBeat(t, s, "n1", false)
	idx := s.store.KindIndex(spec.KindNode)
	beat()
	checkUpgradeBeat(t, s, "n1", true)
	delete(ss, s.cfg.ID)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, _ = leader(t, ss)
	checkUpgradeBeat(t, s, "n1", false)
	beat()
	checkUpgradeBeat(t, s, "n1", true)
	if idx != s.store.KindIndex(spec.KindNode) {
		t.Fatal("unchanged heartbeat or upgrade check rewrote Node")
	}
	if rec := call(t, s, "GET", "/v1/upgrade/status", "", nil); rec.Code != 401 {
		t.Fatal(rec.Code)
	}
}

func TestUpgradeObserver(t *testing.T) {
	ss, m := clusterWithScheme(t, 3, "https")
	s, follower := leader(t, ss)
	const hb = `{"labels":{"zone":"private-zone"},"status":{"version":"v2","installedVersion":"v2","supervisorVersion":"v1","idleUpgrade":"runners","rescue":"consumed","address":"private-agent","ip":"10.0.0.1","cpu":1000,"volumes":{"data":"private-volume"}}}`
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, hb); rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	const endpoint = "https://example.com" + upgradePath
	if rec := call(t, s, "GET", endpoint, tok, nil); rec.Code != 200 || !strings.Contains(rec.Body.String(), "private-volume") || !strings.Contains(rec.Body.String(), `"rescue":"consumed"`) {
		t.Fatal("missing administrator Node details")
	}
	credential, err := ObserverToken(tok, "ops", time.Minute, "upgrade/status")
	if err != nil {
		t.Fatal(err)
	}
	want := []map[string]any{{"fresh": true, "node": map[string]any{
		"kind": "Node", "name": "n1", "version": float64(s.store.KindIndex(spec.KindNode)),
		"spec": map[string]any{"drain": false}, "status": map[string]any{
			"ready": true, "version": "v2", "installedVersion": "v2", "supervisorVersion": "v1", "idleUpgrade": "runners",
		},
	}}}
	for _, server := range []*Server{s, follower} {
		rec := call(t, server, "GET", endpoint, credential, nil)
		var got []map[string]any
		if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(rec.Body.Bytes(), &got) != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("expected only upgrade fields on %s, HTTP %d", server.cfg.ID, rec.Code)
		}
	}
	// A real proxy hop carries neither the original request context nor
	// its grants. The leader must check the forwarded credential itself.
	now := time.Now().Unix()
	expired := signNamed(tok, observerPrefix, "ops", "~upgrade/status", now-60, now) + "~upgrade/status"
	m.mu.Lock()
	next := m.h[s.cfg.ID]
	m.h[s.cfg.ID] = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == upgradePath {
			if r.Header.Get("Authorization") != "Bearer "+credential || r.TLS == nil {
				t.Error("expected observer credential forwarded over TLS")
			}
			r = r.Clone(t.Context())
			r.Header.Set("Authorization", "Bearer "+expired)
		}
		next.ServeHTTP(w, r)
	})
	m.mu.Unlock()
	if rec := call(t, follower, "GET", endpoint, credential, nil); rec.Code != 401 {
		t.Fatal("leader accepted an expired observer", rec.Code)
	}
}

func TestUpgradeObserverScope(t *testing.T) {
	credential, err := ObserverToken(tok, "ops", time.Minute, "upgrade/status")
	if err != nil {
		t.Fatal(err)
	}
	defaultToken, err := ObserverToken(tok, "ops", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	const endpoint = "https://example.com" + upgradePath
	s := &Server{cfg: Config{Token: tok, Scheme: "https", PlainFallback: true}}
	h := s.Authenticated(s.onLeader(func(http.ResponseWriter, *http.Request) { t.Fatal("dispatched read") }))
	check := func(method, path, token, body string, want int) {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || strings.Contains(w.Body.String(), token) {
			t.Fatalf("%s %s: got %d, expected %d and no credential", method, path, w.Code, want)
		}
	}
	check("GET", endpoint, credential, "", 403)
	check("GET", endpoint, defaultToken, "", 401)
	check("GET", endpoint, defaultToken+"~upgrade/status", "", 401)
	check("GET", "http://example.com"+upgradePath, credential, "", 401)
	check("GET", endpoint, credential, "body", 401)
	check("POST", endpoint, credential, "", 401)
	for _, path := range []string{"objects/Node", "objects/Secret/db", "status", "events", "upgrade/status?all=1", "upgrade%2fstatus", "upgrade/status/"} {
		check("GET", "https://example.com/v1/"+path, credential, "", 401)
	}
	w := httptest.NewRecorder()
	srv := new(Server)
	srv.quorumRead(srv.handleUpgradeStatus)(w, httptest.NewRequest("GET", endpoint, nil))
	if w.Code != 401 {
		t.Fatal("tokenless cluster exposed upgrade status")
	}
}

func TestSupervisorTrialAssignments(t *testing.T) {
	n := spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1", UID: 1, Version: 3}}
	objects := map[string][]*spec.Object{spec.KindNode: {n.Object()}}
	for _, phase := range []string{spec.PhaseLost, spec.PhaseRunning, spec.PhasePending, spec.PhaseStopped, spec.PhaseSucceeded, spec.PhaseFailed} {
		for _, node := range []string{"n1", "n2"} {
			in := spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: node + "-" + phase, UID: 2, Version: 3}, Spec: spec.InstanceSpec{Node: node}, Status: spec.InstanceStatus{Phase: phase}}
			objects[spec.KindInstance] = append(objects[spec.KindInstance], in.Object())
		}
	}
	check, err := trialCheck("n1", objects)
	if err != nil || check.Cordoned || check.Assignments == nil || *check.Assignments != 3 {
		t.Fatal("count only unfinished and lost assignments on this node", err)
	}
	objects[spec.KindInstance][0].Spec = nil
	if _, err := trialCheck("n1", objects); err == nil {
		t.Fatal("incomplete view")
	}
}

const trialURL = "https://example.com/v1/upgrade/trial/n1"

func TestSupervisorTrialCheck(t *testing.T) {
	ss, _ := clusterWithScheme(t, 3, "https")
	s, f := leader(t, ss)
	observer, err := ObserverToken(tok, "ops", time.Minute, "upgrade/status")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path, auth string
		want       int
	}{
		{trialURL, observer, 401}, {"/v1/upgrade/trial/n1", tok, 403}, {trialURL + "?extra=1", tok, 400}, {trialURL, tok, 404},
	} {
		if w := call(t, f, "GET", tc.path, tc.auth, nil); w.Code != tc.want {
			t.Fatalf("got HTTP %d want %d", w.Code, tc.want)
		}
	}
	if w := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, `{"status":{"address":"private-address","runtimes":["exec"]}}`); w.Code != 200 {
		t.Fatal("heartbeat", w.Code)
	}
	if w := call(t, s, "POST", "/v1/nodes/n1/spec", tok, `{"unschedulable":true}`); w.Code != 200 {
		t.Fatal("cordon", w.Code)
	}
	n := s.store.Get(spec.KindNode, "n1")
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Config\nname: setup\nspec:\n  data: {key: value}\n"))
	floor := s.store.KindIndex(spec.KindConfig)
	results(t, call(t, s, "POST", "/v1/apply", tok, svc))
	if floor <= n.Version || s.store.Index() <= floor {
		t.Fatal("need distinct Node, watch and store indices")
	}
	for _, srv := range []*Server{s, f} {
		w := call(t, srv, "GET", trialURL, tok, nil)
		var got api.TrialCheck
		dec := json.NewDecoder(w.Body)
		dec.DisallowUnknownFields()
		want := api.TrialCheck{Node: n.Name, UID: n.UID, Version: n.Version, WatchIndex: floor, Cordoned: true, Assignments: new(int)}
		if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || dec.Decode(&got) != nil || !reflect.DeepEqual(got, want) {
			t.Fatal("wrong trial projection", w.Code, got)
		}
	}
}

func TestUpgradeWithoutQuorum(t *testing.T) {
	ss, _ := clusterWithScheme(t, 3, "https")
	s, _ := leader(t, ss)
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, `{"status":{"version":"v2"}}`); rec.Code != 200 {
		t.Fatal(rec.Code)
	}
	checkUpgradeBeat(t, s, "n1", true)
	for _, other := range ss {
		if other != s {
			if err := other.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if rec := call(t, s, "GET", trialURL, tok, nil); rec.Code != 503 {
		t.Fatalf("trial without quorum: %d", rec.Code)
	}
	if rec := call(t, s, "GET", "/v1/upgrade/status", tok, nil); rec.Code != 503 {
		t.Fatalf("upgrade without quorum: %d", rec.Code)
	}
}

func TestUpgradeExpired(t *testing.T) {
	seen := time.Now()
	s := &Server{
		cfg:        Config{HeartbeatTTL: time.Minute},
		leaderTerm: 2, leaderSince: seen.Add(-time.Second),
		beats: map[string]time.Time{"n1": seen}, beatVersions: map[string]uint64{"n1": 4},
	}
	n := &spec.Node{Meta: spec.Meta{Name: "n1", Version: 4}, Status: spec.NodeStatus{Ready: true}}
	if !s.heartbeatFreshLocked(n, 2, seen, nil) || s.heartbeatFreshLocked(n, 2, seen.Add(time.Minute), nil) {
		t.Fatal("expected fresh heartbeat only before the timeout")
	}
}
