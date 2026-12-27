package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/pki"
	"github.com/zoctl/nothing/internal/spec"
)

const tok = "t0k"

// mem routes requests to servers by host, with no listeners.
type mem struct {
	mu sync.Mutex
	h  map[string]http.Handler
}

func (m *mem) RoundTrip(req *http.Request) (*http.Response, error) {
	m.mu.Lock()
	h := m.h[req.URL.Host]
	m.mu.Unlock()
	if h == nil {
		return nil, fmt.Errorf("dial %s: connection refused", req.URL.Host)
	}
	rec := httptest.NewRecorder()
	req = req.Clone(req.Context())
	if req.URL.Scheme == "https" {
		req.TLS = &tls.ConnectionState{}
	}
	h.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func cluster(t testing.TB, n int) (map[string]*Server, *mem) {
	return clusterWithScheme(t, n, "http")
}

func clusterWithScheme(t testing.TB, n int, scheme string) (map[string]*Server, *mem) {
	return testServers(t, n, scheme, Config{})
}

func testServers(t testing.TB, n int, scheme string, settings Config) (map[string]*Server, *mem) {
	m := &mem{h: map[string]http.Handler{}}
	var peers []string
	for i := 1; i <= n; i++ {
		peers = append(peers, fmt.Sprintf("s%d:4650", i))
	}
	dir := t.TempDir()
	out := map[string]*Server{}
	for _, id := range peers {
		s, err := New(Config{ID: id, Peers: peers, Dir: filepath.Join(dir, id), Token: tok, HTTP: &http.Client{Transport: m},
			Scheme: scheme, Workers: settings.Workers, RaftEvents: settings.RaftEvents, Audit: settings.Audit, Namespaces: settings.Namespaces,
			StageSigner: settings.StageSigner, OperatorRolesFile: settings.OperatorRolesFile,
			Tick: 50 * time.Millisecond, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		out[id] = s
		m.mu.Lock()
		m.h[id] = s.Authenticated(s.Handler())
		m.mu.Unlock()
	}
	return out, m
}

func leader(t testing.TB, ss map[string]*Server) (*Server, *Server) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var l, f *Server
		for _, s := range ss {
			if s.Raft().Ready() {
				l = s
			} else {
				f = s
			}
		}
		if l != nil {
			return l, f
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader")
	return nil, nil
}

// Wait for the controller's first write for this generation before pinning
// a Service version or the Service index in an approval.
func waitServiceStatus(t *testing.T, s *Server, name string) *spec.Object {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for {
		index := s.store.KindIndex(spec.KindService)
		o := s.store.Get(spec.KindService, name)
		if o == nil {
			t.Fatalf("missing Service/%s", name)
		}
		svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
		if err != nil {
			t.Fatal(err)
		}
		if svc.Status.Generation == svc.Generation {
			return o
		}
		if ctx.Err() != nil {
			t.Fatalf("waiting for Service/%s status at generation %d: %v", name, svc.Generation, ctx.Err())
		}
		s.store.Wait(ctx, index, spec.KindService)
	}
}
func call(t testing.TB, s *Server, method, path, auth string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var b []byte
	switch v := body.(type) {
	case nil:
	case string:
		b = []byte(v)
	default:
		b, _ = json.Marshal(v)
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(b))
	if auth != "" {
		req.Header.Set("Authorization", "Bearer "+auth)
	}
	rec := httptest.NewRecorder()
	s.Authenticated(s.Handler()).ServeHTTP(rec, req)
	return rec
}

func results(t *testing.T, rec *httptest.ResponseRecorder) []ApplyResult {
	t.Helper()
	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	var rs []ApplyResult
	json.Unmarshal(rec.Body.Bytes(), &rs)
	return rs
}

const svc = "kind: Service\nname: s\nspec:\n  run: {exec: sleep 60}\n  ports: [http]\n  labels: {metrics: http, metricsPath: m}\n"

func TestApplyAndStatus(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)

	if rec := call(t, s, "POST", "/v1/apply", "", svc); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d", rec.Code)
	}
	if rs := results(t, call(t, s, "POST", "/v1/apply?dry=1", tok, svc)); rs[0].Action != "created" {
		t.Fatalf("dry: %+v", rs)
	}
	if s.Store().Get(spec.KindService, "s") != nil {
		t.Fatal("a dry run wrote")
	}
	if rs := results(t, call(t, s, "POST", "/v1/apply", tok, svc)); rs[0].Action != "created" || rs[0].Generation != 1 {
		t.Fatalf("apply: %+v", rs)
	}
	if rs := results(t, call(t, s, "POST", "/v1/apply", tok, svc)); rs[0].Action != "unchanged" {
		t.Fatalf("again: %+v", rs)
	}
	if rs := results(t, call(t, s, "POST", "/v1/apply", tok, strings.Replace(svc, "60", "61", 1))); rs[0].Action != "changed" || rs[0].Generation != 2 {
		t.Fatalf("change: %+v", rs)
	}

	// A node comes up and gets the instance.
	hb := node.Heartbeat{Labels: map[string]string{"obs-storage": "true"}, Status: spec.NodeStatus{IP: "10.0.0.1", Address: "n1:4650", Ready: true, Runtimes: []string{"exec"}}}
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, hb); rec.Code != 200 {
		t.Fatalf("heartbeat: %d %s", rec.Code, rec.Body)
	}
	var in *spec.Object
	deadline := time.Now().Add(5 * time.Second)
	for in == nil && time.Now().Before(deadline) {
		if objs, _ := s.Store().List(spec.KindInstance, nil); len(objs) == 1 {
			in = objs[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	if in == nil {
		t.Fatal("no instance")
	}
	running := spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}
	written := func(rec *httptest.ResponseRecorder) int {
		var out map[string]int
		json.Unmarshal(rec.Body.Bytes(), &out)
		return out["written"]
	}
	// A stale UID or another node's word changes nothing.
	if n := written(call(t, s, "POST", "/v1/nodes/n1/status", tok, []node.StatusUpdate{{Name: in.Name, UID: in.UID + 1, Status: running}})); n != 0 {
		t.Fatalf("stale uid wrote %d", n)
	}
	if n := written(call(t, s, "POST", "/v1/nodes/n2/status", tok, []node.StatusUpdate{{Name: in.Name, UID: in.UID, Status: running}})); n != 0 {
		t.Fatalf("other node wrote %d", n)
	}
	if n := written(call(t, s, "POST", "/v1/nodes/n1/status", tok, []node.StatusUpdate{{Name: in.Name, UID: in.UID, Status: running}})); n != 1 {
		t.Fatalf("status wrote %d", n)
	}
	got, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](s.Store().Get(spec.KindInstance, in.Name))
	if got.Status.Phase != spec.PhaseRunning || got.Spec.Node != "n1" {
		t.Fatalf("%+v", got)
	}
	got2 := got

	rec := call(t, s, "GET", "/v1/metrics", tok, nil)
	for _, want := range []string{
		"\nnothing_raft_leader 1\n",
		"\nnothing_raft_peers 1\n",
		"\nnothing_raft_failure_tolerance 0\n",
		`nothing_node_ready{node="n1",unschedulable="false"} 1`,
		`nothing_instances{owner="Service/s",phase="running"} 1`,
		`nothing_service_replicas{service="s",state="wanted"} 1`,
		fmt.Sprintf(`nothing_instance_restarts{owner="Service/s",name=%q} 0`, in.Name),
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("metrics lack %q:\n%s", want, rec.Body)
		}
	}

	if strings.Contains(rec.Body.String(), "nothing_tls_") {
		t.Errorf("a certificate's end from a server without TLS:\n%s", rec.Body)
	}
	s.cfg.CertEnds = func() time.Time { return time.Unix(1900000000, 0) }
	if rec := call(t, s, "GET", "/v1/metrics", tok, nil); !strings.Contains(rec.Body.String(), "\nnothing_tls_certificate_not_after_seconds 1.9e+09\n") {
		t.Errorf("metrics lack the certificate's end:\n%s", rec.Body)
	}
	s.cfg.CertEnds = nil

	var ts []target
	json.Unmarshal(call(t, s, "GET", "/v1/targets", tok, nil).Body.Bytes(), &ts)
	if len(ts) != 2 || ts[0].Labels["job"] != "nothing" || ts[0].Labels["instance"] != "s1:4650" {
		t.Fatalf("targets %+v", ts)
	}
	// Servers that speak TLS are scraped over it; the instances' own
	// ports are theirs to say.
	if _, has := ts[0].Labels["__scheme__"]; has {
		t.Fatalf("a scheme for a server without TLS: %+v", ts[0])
	}
	s.cfg.Scheme = "https"
	var over []target
	json.Unmarshal(call(t, s, "GET", "/v1/targets", tok, nil).Body.Bytes(), &over)
	if len(over) != 2 || over[0].Labels["__scheme__"] != "https" || over[1].Labels["__scheme__"] != "" {
		t.Fatalf("targets with TLS %+v", over)
	}
	s.cfg.Scheme = "http"
	if got := ts[1]; got.Targets[0] != fmt.Sprintf("10.0.0.1:%d", got2.Spec.Ports["http"]) || got.Labels["instance"] != "n1" || got.Labels["job"] != "s" || got.Labels["__metrics_path__"] != "/m" {
		t.Fatalf("instance target %+v", got)
	}
	ts = nil
	json.Unmarshal(call(t, s, "GET", "/v1/targets?nodes=9100", tok, nil).Body.Bytes(), &ts)
	if len(ts) != 3 || ts[0].Targets[0] != "10.0.0.1:9100" || ts[0].Labels["job"] != "node" || ts[0].Labels["instance"] != "n1" || ts[0].Labels["label_obs_storage"] != "true" {
		t.Fatalf("node targets %+v", ts)
	}
	ts = nil
	json.Unmarshal(call(t, s, "GET", "/v1/targets?nodes=9100&nodeSelector=!obs-storage", tok, nil).Body.Bytes(), &ts)
	if len(ts) != 2 || ts[0].Labels["job"] == "node" {
		t.Fatalf("nodeSelector kept n1: %+v", ts)
	}
	if rec := call(t, s, "GET", "/v1/targets?nodes=x", tok, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("nodes=x: %d", rec.Code)
	}
}

func TestSecrets(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	sec := "kind: Secret\nname: db\nspec:\n  data: {password: hunter2}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, sec))
	if rs := results(t, call(t, s, "POST", "/v1/apply", tok, sec)); rs[0].Action != "unchanged" {
		t.Fatalf("sealed secret compared as changed: %+v", rs)
	}
	if snap, _ := s.Store().Snapshot(); bytes.Contains(snap, []byte("hunter2")) {
		t.Fatal("stored in the clear")
	}
	if body := call(t, s, "GET", "/v1/objects/secrets/db", tok, nil).Body.String(); strings.Contains(body, "hunter2") || !strings.Contains(body, "password") {
		t.Fatalf("hidden: %s", body)
	}
	if body := call(t, s, "GET", "/v1/objects/secrets/db?reveal=1", tok, nil).Body.String(); !strings.Contains(body, "hunter2") {
		t.Fatalf("revealed: %s", body)
	}
}

// A follower hands writes to the leader.
func TestForward(t *testing.T) {
	ss, _ := cluster(t, 3)
	l, f := leader(t, ss)
	deadline := time.Now().Add(5 * time.Second)
	for f.Raft().Leader() == "" && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if rs := results(t, call(t, f, "POST", "/v1/apply", tok, svc)); rs[0].Action != "created" {
		t.Fatalf("forwarded apply: %+v", rs)
	}
	if l.Store().Get(spec.KindService, "s") == nil {
		t.Fatal("not on the leader")
	}
	// A request already forwarded once isn't sent on again.
	req := httptest.NewRequest("POST", "/v1/apply", strings.NewReader(svc))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("X-Nothing-Forwarded", "elsewhere")
	rec := httptest.NewRecorder()
	Auth(tok, f.Handler()).ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("loop guard: %d %s", rec.Code, rec.Body)
	}
}

// The scrape token reads the metrics and the targets and nothing else.
func TestScrapeToken(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
	h := Auth(tok, ok)
	scrape := ScrapeToken(tok)
	if scrape == tok || scrape != ScrapeToken(tok) || scrape == ScrapeToken("other") {
		t.Fatal("scrape token isn't a fixed function of the cluster token")
	}
	for _, c := range []struct {
		method, path, token string
		code                int
	}{
		{"GET", "/v1/metrics", scrape, 200},
		{"GET", "/v1/targets", scrape, 200},
		{"GET", "/v1/objects/Secret", scrape, 401},
		{"POST", "/v1/metrics", scrape, 401},
		{"GET", "/v1/secrets/x/reveal", scrape, 401},
		{"GET", "/v1/objects/Secret", tok, 200},
		{"GET", "/v1/metrics", "nope", 401},
	} {
		req := httptest.NewRequest(c.method, c.path, nil)
		req.Header.Set("Authorization", "Bearer "+c.token)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != c.code {
			t.Errorf("%s %s: %d, want %d", c.method, c.path, rec.Code, c.code)
		}
	}
}

func TestMetricsPut(t *testing.T) {
	var out bytes.Buffer
	m := &metrics{w: &out}
	m.help("x_total", "counter", "things")
	m.put("x_total", nil, 3)
	m.put("x", []string{"a", "plain", "b", "q\"uo\\te\nline"}, 0.25)
	m.put("x", []string{"a", ""}, 1.5e21)
	m.put("x", []string{"a", "é"}, -1)
	m.flush()
	want := "# HELP x_total things\n# TYPE x_total counter\nx_total 3\n" +
		"x{a=\"plain\",b=\"q\\\"uo\\\\te\\nline\"} 0.25\n" +
		"x{a=\"\"} 1.5e+21\n" +
		"x{a=\"é\"} -1\n"
	if out.String() != want {
		t.Fatalf("got\n%s\nwant\n%s", out.String(), want)
	}
}

// A cluster with its CA in the Secret cluster-ca signs a node's request,
// for whoever has the cluster token and nobody else; without the Secret
// it signs nothing.
func TestSignsCertificates(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	key, err := pki.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	req, _ := pki.NewRequest(key, []string{"node1", "10.0.0.11"})
	ask := map[string]any{"request": string(req), "days": 20}
	if rec := call(t, s, "POST", "/v1/certificates", tok, ask); rec.Code != http.StatusNotFound {
		t.Fatalf("without a CA: %d %s", rec.Code, rec.Body)
	}
	caCert, caKey, err := pki.NewCA("test", 3650)
	if err != nil {
		t.Fatal(err)
	}
	sec := []*spec.Object{{Meta: spec.Meta{Kind: spec.KindSecret, Name: CASecret}}}
	sec[0].Spec, _ = json.Marshal(spec.SecretSpec{Data: map[string]string{"cert": string(caCert), "key": string(caKey)}})
	results(t, call(t, s, "POST", "/v1/apply", tok, sec))

	for _, auth := range []string{"", "wrong", ScrapeToken(tok)} {
		if rec := call(t, s, "POST", "/v1/certificates", auth, ask); rec.Code != http.StatusUnauthorized {
			t.Fatalf("with the token %q: %d %s", auth, rec.Code, rec.Body)
		}
	}
	// Signing is a POST only: nothing that can be followed as a link.
	for _, method := range []string{"GET", "PUT", "DELETE"} {
		if rec := call(t, s, method, "/v1/certificates", tok, ask); rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s: %d %s", method, rec.Code, rec.Body)
		}
	}
	rec := call(t, s, "POST", "/v1/certificates", tok, ask)
	var out struct {
		Certificate string `json:"certificate"`
	}
	if json.Unmarshal(rec.Body.Bytes(), &out); rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if err := pki.Check(caCert, []byte(out.Certificate), key, []string{"node1", "10.0.0.11"}, 19); err != nil {
		t.Fatal(err)
	}
	if err := pki.Check(caCert, []byte(out.Certificate), key, []string{"node1"}, 21); err == nil {
		t.Fatal("good for longer than the 20 days asked")
	}
	if strings.Contains(rec.Body.String(), "PRIVATE") {
		t.Fatal("the answer has a key in it")
	}
	// No days, or more than a certificate gets: the most it gets.
	for _, days := range []int{0, 100000} {
		ask["days"] = days
		rec := call(t, s, "POST", "/v1/certificates", tok, ask)
		json.Unmarshal(rec.Body.Bytes(), &out)
		_, end, err := pki.Names([]byte(out.Certificate))
		if err != nil || time.Until(end) > certDays*24*time.Hour+time.Minute || time.Until(end) < (certDays-1)*24*time.Hour {
			t.Fatalf("days %d: ends %v, %v (%d %s)", days, end, err, rec.Code, rec.Body)
		}
	}
	for name, bad := range map[string]any{
		"nothing":        map[string]any{},
		"not a request":  map[string]any{"request": "hello"},
		"a certificate":  map[string]any{"request": string(caCert)},
		"the CA's key":   map[string]any{"request": string(caKey)},
		"not an object":  "[]",
		"a huge request": map[string]any{"request": strings.Repeat("x", 100<<10)},
	} {
		if rec := call(t, s, "POST", "/v1/certificates", tok, bad); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", name, rec.Code, rec.Body)
		}
	}
	// A Secret that isn't a CA is the cluster's fault, and says so.
	sec[0].Spec, _ = json.Marshal(spec.SecretSpec{Data: map[string]string{"cert": string(caCert), "key": string(key)}})
	results(t, call(t, s, "POST", "/v1/apply", tok, sec))
	ask["days"] = 20
	if rec := call(t, s, "POST", "/v1/certificates", tok, ask); rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), CASecret) {
		t.Fatalf("with another key in the Secret: %d %s", rec.Code, rec.Body)
	}
}
