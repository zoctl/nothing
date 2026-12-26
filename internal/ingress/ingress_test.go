package ingress

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// backends answers as whichever host:port was dialed; down ones refuse.
type backends struct {
	mu   sync.Mutex
	down map[string]bool
	hits []string
}

func (b *backends) RoundTrip(req *http.Request) (*http.Response, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.down[req.URL.Host] {
		return nil, &netErr{}
	}
	b.hits = append(b.hits, req.URL.Host)
	rec := httptest.NewRecorder()
	fmt.Fprintf(rec, "%s %s %s", req.URL.Host, req.Host, req.URL.Path)
	if req.Body != nil {
		if sent, _ := io.ReadAll(req.Body); len(sent) > 0 {
			fmt.Fprintf(rec, " %s", sent)
		}
	}
	return rec.Result(), nil
}

type netErr struct{}

func (*netErr) Error() string   { return "dial: connection refused" }
func (*netErr) Timeout() bool   { return false }
func (*netErr) Temporary() bool { return false }

func objs(t *testing.T) []*spec.Object {
	parsed, err := spec.ParseYAML([]byte(`
kind: Route
name: web
spec: {host: Web.Example.com, service: web}
---
kind: Route
name: api
spec: {host: web.example.com, path: /api, service: api, port: admin}
`))
	if err != nil {
		t.Fatal(err)
	}
	node := func(name, ip string, ready bool) *spec.Object {
		return (&spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: name}, Status: spec.NodeStatus{IP: ip, Ready: ready}}).Object()
	}
	inst := func(name, svc, node string, ready bool, ports ...string) *spec.Object {
		in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: name, Owner: "Service/" + svc},
			Spec:   spec.InstanceSpec{Node: node, Desired: spec.DesiredRun, Ports: map[string]int{}},
			Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: ready}}
		for i, p := range ports {
			in.Spec.Template.Ports = append(in.Spec.Template.Ports, spec.Port{Name: p})
			in.Spec.Ports[p] = 20000 + i
		}
		return in.Object()
	}
	return append(parsed,
		node("a", "10.0.0.1", true), node("b", "10.0.0.2", true), node("c", "10.0.0.3", false),
		inst("web-1", "web", "a", true, "http"),
		inst("web-2", "web", "b", true, "http"),
		inst("web-3", "web", "b", false, "http"),
		inst("web-4", "web", "c", true, "http"),
		inst("api-1", "api", "a", true, "http", "admin"),
	)
}

func get(r *Router, host, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://"+host+path, nil))
	return rec
}

func TestRoutes(t *testing.T) {
	b := &backends{down: map[string]bool{}}
	r := New(Config{Transport: b})
	r.Update(objs(t))
	seen := map[string]bool{}
	for range 4 {
		rec := get(r, "web.example.com:8080", "/x")
		body, _ := io.ReadAll(rec.Body)
		seen[strings.Fields(string(body))[0]] = true
	}
	if len(seen) != 2 || !seen["10.0.0.1:20000"] || !seen["10.0.0.2:20000"] {
		t.Fatalf("web backends %v", seen)
	}
	if body := get(r, "web.example.com", "/api/v1").Body.String(); body != "10.0.0.1:20001 web.example.com /api/v1" {
		t.Fatalf("api: %q", body)
	}
	if body := get(r, "web.example.com", "/apix").Body.String(); strings.Contains(body, "20001") {
		t.Fatalf("/apix went to api: %q", body)
	}
	// One down: requests without a body go to the other.
	b.down["10.0.0.1:20000"] = true
	for range 3 {
		if rec := get(r, "web.example.com", "/"); rec.Code != 200 || !strings.HasPrefix(rec.Body.String(), "10.0.0.2") {
			t.Fatalf("with a backend down: %d %q", rec.Code, rec.Body.String())
		}
	}
	// A push with a body goes to the other one too, body and all.
	for range 3 {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "http://web.example.com/insert", strings.NewReader("lines")))
		if rec.Code != 200 || rec.Body.String() != "10.0.0.2:20000 web.example.com /insert lines" {
			t.Fatalf("post with a backend down: %d %q", rec.Code, rec.Body.String())
		}
	}
	if rec := get(r, "nope.example.com", "/"); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown host: %d", rec.Code)
	}
	if rec := get(r, "nope.example.com", "/healthz"); rec.Code != http.StatusOK {
		t.Fatalf("healthz: %d", rec.Code)
	}
}

func TestDownAndTLS(t *testing.T) {
	o, _ := spec.ParseYAML([]byte("kind: Route\nname: x\nspec: {host: x.example.com, service: x, backendTLS: missing}"))
	var logs []string
	r := New(Config{Transport: &backends{}, Logf: func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) }})
	r.Update(o)
	if rec := get(r, "x.example.com", "/"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("no instances: %d", rec.Code)
	}
	if len(logs) != 1 || !strings.Contains(logs[0], `no secret "missing"`) {
		t.Fatalf("logs %v", logs)
	}
	if _, err := r.transport("s", map[string]string{"ca": "junk"}, "x", false); err == nil {
		t.Fatal("bad ca accepted")
	}
}

// resets fails every request after "sending" it, the way a backend that
// dies mid-request does: a network error that isn't a failed dial.
type resets struct {
	mu   sync.Mutex
	hits int
}

type resetErr struct{}

func (*resetErr) Error() string   { return "read: connection reset by peer" }
func (*resetErr) Timeout() bool   { return false }
func (*resetErr) Temporary() bool { return false }

func (b *resets) RoundTrip(req *http.Request) (*http.Response, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hits++
	return nil, &resetErr{}
}

// A request an instance may have seen is sent to another one only when
// doing it twice is harmless.
func TestRetryOnlyWhatIsSafeToRepeat(t *testing.T) {
	for method, want := range map[string]int{http.MethodPost: 1, http.MethodDelete: 1, http.MethodGet: 2} {
		b := &resets{}
		r := New(Config{Transport: b, TryFor: 300 * time.Millisecond})
		r.Update(objs(t))
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(method, "http://web.example.com/x", nil))
		if rec.Code != http.StatusBadGateway {
			t.Errorf("%s: %d", method, rec.Code)
		}
		if (want == 1 && b.hits != 1) || (want > 1 && b.hits < 2) {
			t.Errorf("%s was sent %d times", method, b.hits)
		}
	}
}

// A route that asks for TLS to its backends never falls back to plain
// HTTP when the secret is missing or broken.
func TestBackendTLSFailsClosed(t *testing.T) {
	o := objs(t)
	extra, _ := spec.ParseYAML([]byte("kind: Route\nname: tls\nspec: {host: tls.example.com, service: web, backendTLS: missing}"))
	b := &backends{down: map[string]bool{}}
	r := New(Config{Transport: b})
	r.Update(append(o, extra...))
	if rec := get(r, "tls.example.com", "/"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("no TLS secret: %d %q", rec.Code, rec.Body)
	}
	if len(b.hits) != 0 {
		t.Fatalf("sent in the clear to %v", b.hits)
	}
}

func TestHostWithTrailingDot(t *testing.T) {
	r := New(Config{Transport: &backends{down: map[string]bool{}}})
	r.Update(objs(t))
	if rec := get(r, "web.example.com.", "/x"); rec.Code != 200 {
		t.Fatalf("host with its dot: %d", rec.Code)
	}
}

// A body shorter than it said isn't sent on as if whole.
func TestShortBody(t *testing.T) {
	b := &backends{down: map[string]bool{}}
	r := New(Config{Transport: b})
	r.Update(objs(t))
	req := httptest.NewRequest(http.MethodPost, "http://web.example.com/insert", strings.NewReader("abc"))
	req.ContentLength = 10
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || len(b.hits) != 0 {
		t.Fatalf("short body: %d, sent to %v", rec.Code, b.hits)
	}
}

// Transports of secrets no route uses any more are let go.
func TestOldTLSTransportsGo(t *testing.T) {
	r := New(Config{Transport: &backends{}})
	ca := testCA(t)
	route, _ := spec.ParseYAML([]byte("kind: Route\nname: x\nspec: {host: x.example.com, service: x, backendTLS: tls}"))
	for i := range 5 {
		sec := &spec.Object{Meta: spec.Meta{Kind: spec.KindSecret, Name: "tls"}}
		sec.Spec, _ = json.Marshal(spec.SecretSpec{Data: spec.StringMap{"ca": ca + strings.Repeat("\n", i)}})
		r.Update(append([]*spec.Object{sec}, route...))
	}
	r.mu.Lock()
	n := len(r.secure)
	r.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d TLS transports kept for one route", n)
	}
}

func testCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}

// The request counter that picks an instance never goes negative as an
// index, on 32-bit machines either (linux/arm), where it wraps after 2^31
// requests.
func TestTurnsPastTheCounterWrapping(t *testing.T) {
	b := &backends{down: map[string]bool{}}
	r := New(Config{Transport: b})
	r.Update(objs(t))
	for _, at := range []uint64{1<<31 - 1, 1<<32 - 1, 1<<63 - 1, 1<<64 - 2} {
		r.next.Store(at)
		for range 3 {
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, httptest.NewRequest("GET", "http://web.example.com/", nil))
			if rec.Code != 200 {
				t.Fatalf("at %d: %d %s", at, rec.Code, rec.Body)
			}
		}
	}
}

// An instance's address is kept from one watch to the next, and made
// again when its node's address or the port asked of it is another: two
// routes can ask the same instance for different ports.
func TestBackendsFollowTheNodeAndThePort(t *testing.T) {
	routes, err := spec.ParseYAML([]byte(`
kind: Route
name: api
spec: {host: api.example.com, service: api}
---
kind: Route
name: admin
spec: {host: admin.example.com, service: api, port: admin}
---
kind: Route
name: one
spec: {host: one.example.com, service: one}
`))
	if err != nil {
		t.Fatal(err)
	}
	node := func(ip string) *spec.Object {
		return (&spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "a"}, Status: spec.NodeStatus{IP: ip, Ready: true}}).Object()
	}
	in := (&spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "api-1", Owner: "Service/api"},
		Spec: spec.InstanceSpec{Node: "a", Desired: spec.DesiredRun, Ports: map[string]int{"http": 20000, "admin": 20001},
			Template: spec.Template{Ports: []spec.Port{{Name: "http"}, {Name: "admin"}}}},
		Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}}).Object()
	// One asked for the same port every time, so nothing but its node
	// makes its address again.
	one := (&spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "one-1", Owner: "Service/one"},
		Spec: spec.InstanceSpec{Node: "a", Desired: spec.DesiredRun, Ports: map[string]int{"http": 20002},
			Template: spec.Template{Ports: []spec.Port{{Name: "http"}}}},
		Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}}).Object()
	r := New(Config{Transport: okTransport{}})
	backends := func(host string) string {
		rt := r.match(host, "/")
		if rt == nil {
			t.Fatalf("no route for %s", host)
		}
		return strings.Join(rt.backends, ",")
	}
	check := func(when, api, admin string) {
		t.Helper()
		ip, _, _ := strings.Cut(api, ":")
		if got := backends("one.example.com"); got != ip+":20002" {
			t.Errorf("%s: one goes to %q, want %q", when, got, ip+":20002")
		}
		if got := backends("api.example.com"); got != api {
			t.Errorf("%s: api goes to %q, want %q", when, got, api)
		}
		if got := backends("admin.example.com"); got != admin {
			t.Errorf("%s: admin goes to %q, want %q", when, got, admin)
		}
	}
	for range 2 { // the second time from what the first kept
		r.Update(append(slices.Clone(routes), node("10.0.0.1"), in, one))
		check("at first", "10.0.0.1:20000", "10.0.0.1:20001")
	}
	// The node comes back with another address; the instance is the same
	// object, as a watch brings it.
	for range 2 {
		r.Update(append(slices.Clone(routes), node("10.0.0.9"), in, one))
		check("moved", "10.0.0.9:20000", "10.0.0.9:20001")
	}
	// The routes the other way round.
	r.Update([]*spec.Object{routes[2], routes[1], routes[0], node("10.0.0.9"), in, one})
	check("turned", "10.0.0.9:20000", "10.0.0.9:20001")
}
