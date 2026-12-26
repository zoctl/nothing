package ingress

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/zoctl/nothing/internal/pki"
	"github.com/zoctl/nothing/internal/spec"
)

func TestCanaryValidation(t *testing.T) {
	const route = "kind: Route\nname: test\nspec: {host: web.example.com, service: web, %s}"
	for _, fields := range []string{
		"canaryPercent: 0",
		"canaryService: preview, canaryPercent: 20",
		"canaryPercent: 20",
		"canaryService: preview",
		"canaryService: web, canaryPercent: 20",
		"canaryService: bad.name, canaryPercent: 20",
		"canaryService: preview, canaryPercent: -1",
		"canaryService: preview, canaryPercent: 0",
		"canaryService: preview, canaryPercent: 100",
	} {
		if fields != "canaryService: preview, canaryPercent: 20" {
			fields = "port: http, " + fields
		}
		if _, err := spec.ParseYAML([]byte(fmt.Sprintf(route, fields))); err == nil {
			t.Errorf("accepted %s", fields)
		}
	}
	for _, percent := range []int{1, 99} {
		fields := fmt.Sprintf("port: http, canaryService: preview, canaryPercent: %d", percent)
		if _, err := spec.ParseYAML([]byte(fmt.Sprintf(route, fields))); err != nil {
			t.Error(err)
		}
	}
}

func canaryObjects(t *testing.T, percent int, extra string) []*spec.Object {
	t.Helper()
	routes, err := spec.ParseYAML([]byte(fmt.Sprintf(`
kind: Route
name: split
spec:
  host: web.example.com
  path: /split
  port: http
  service: web
  canaryService: preview
  canaryPercent: %d
  %s
`, percent, extra)))
	if err != nil {
		t.Fatal(err)
	}
	preview := &spec.Instance{
		Meta:   spec.Meta{Kind: spec.KindInstance, Name: "preview-1", Owner: "Service/preview"},
		Spec:   spec.InstanceSpec{Node: "a", Desired: spec.DesiredRun, Ports: map[string]int{"http": 21000}},
		Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true},
	}
	preview.Spec.Template.Ports = []spec.Port{{Name: "admin"}, {Name: "http"}}
	preview.Spec.Ports["admin"] = 21001
	return append(objs(t), routes[0], preview.Object())
}

func TestCanarySplit(t *testing.T) {
	for _, percent := range []int{26, 50} {
		b := &backends{}
		r := New(Config{Transport: b})
		o := canaryObjects(t, percent, "")
		counts := map[string]int{}
		for range 100 {
			// Neither a watch nor traffic for a different path takes a turn.
			r.Update(o)
			get(r, "web.example.com", "/api")
			rec := get(r, "web.example.com", "/split/x")
			if rec.Code != http.StatusOK {
				t.Fatalf("split: %d", rec.Code)
			}
			counts[strings.Fields(rec.Body.String())[0]]++
		}
		primary := (100 - percent) / 2
		want := map[string]int{"10.0.0.1:20000": primary, "10.0.0.2:20000": primary, "10.0.0.1:21000": percent}
		if !maps.Equal(counts, want) {
			t.Errorf("%d%%: got %v, want %v", percent, counts, want)
		}
		// Without a ready canary all traffic stays on the primary.
		r.Update(o[:len(o)-1])
		for range 4 {
			if rec := get(r, "web.example.com", "/split"); rec.Code != 200 || !strings.Contains(rec.Body.String(), ":20000 ") {
				t.Fatalf("no preview: %d %q", rec.Code, rec.Body)
			}
		}
	}
}

func TestCanaryPrimaryLossAndRetry(t *testing.T) {
	b := &backends{down: map[string]bool{"10.0.0.2:20000": true}}
	r := New(Config{Transport: b})
	objects := canaryObjects(t, 50, "")
	r.Update(objects)
	if rec := get(r, "web.example.com", "/split"); rec.Code != 200 || !strings.Contains(rec.Body.String(), "10.0.0.1:20000 ") {
		t.Fatalf("primary retry: %d %s", rec.Code, rec.Body)
	}
	r.Update(slices.DeleteFunc(objects, func(o *spec.Object) bool { return o.Owner == "Service/web" }))
	for _, want := range []int{200, 503} {
		if rec := get(r, "web.example.com", "/split"); rec.Code != want {
			t.Fatalf("primary down: got %d want %d", rec.Code, want)
		}
	}
}

type failedDial struct{ attempts []string }

func (d *failedDial) RoundTrip(req *http.Request) (*http.Response, error) {
	d.attempts = append(d.attempts, req.URL.Host)
	return nil, fmt.Errorf("%s: %w", req.URL, &netErr{})
}

func TestCanaryWritesAreNotRetried(t *testing.T) {
	d := &failedDial{}
	var logs strings.Builder
	r := New(Config{Transport: d, Logf: func(f string, args ...any) { fmt.Fprintf(&logs, f, args...) }})
	r.Update(canaryObjects(t, 50, ""))
	const target = "http://web.example.com/split?token=private-marker"
	for _, req := range []*http.Request{
		httptest.NewRequest(http.MethodPost, target, strings.NewReader("data")),
		httptest.NewRequest(http.MethodDelete, target, nil),
	} {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("%s: %d", req.Method, rec.Code)
		}
		if strings.Contains(logs.String(), "private-marker") || strings.Contains(rec.Body.String(), "private-marker") {
			t.Error("transport error exposed a query credential")
		}
	}
	if !slices.Equal(d.attempts, []string{"10.0.0.2:20000", "10.0.0.1:21000"}) {
		t.Errorf("write attempts %v", d.attempts)
	}
}

func TestCanaryTransportDoesNotReplayWrites(t *testing.T) {
	var mu sync.Mutex
	var writes []*http.Request
	tr := Config{}.newTransport(nil)
	defer tr.CloseIdleConnections()
	tr.DialContext = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			br := bufio.NewReader(server)
			for {
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				req.Body.Close()
				if req.Method != http.MethodGet {
					mu.Lock()
					writes = append(writes, req)
					mu.Unlock()
					return // The backend took the write but died before replying.
				}
				fmt.Fprint(server, "HTTP/1.1 204 No Content\r\n\r\n")
			}
		}()
		return client, nil
	}
	r := New(Config{Transport: tr})
	r.Update(canaryObjects(t, 50, ""))
	// Warm both primary instances and the canary. Transport only replays
	// a keyed POST on a connection it has already used successfully.
	for range 4 {
		if rec := get(r, "web.example.com", "/split"); rec.Code != http.StatusNoContent {
			t.Fatalf("warmup: %d", rec.Code)
		}
	}
	keys := []string{"Idempotency-Key", "X-Idempotency-Key"}
	for _, key := range keys {
		req := httptest.NewRequest(http.MethodPost, "http://web.example.com/split", nil)
		req.Header.Set(key, "write-once")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("%s: %d", key, rec.Code)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(writes) != len(keys) {
		t.Fatalf("backend received %d writes, want %d", len(writes), len(keys))
	}
	for i, req := range writes {
		if req.Header.Get(keys[i]) != "write-once" || req.Host != "web.example.com" || req.Header.Get("X-Forwarded-Host") != req.Host {
			t.Errorf("write %d: host %q, headers %v", i, req.Host, req.Header)
		}
	}
}

func TestCanaryTLS(t *testing.T) {
	b := &backends{}
	r := New(Config{Transport: b})
	o := canaryObjects(t, 50, "backendTLS: tls")
	r.Update(o)
	for range 2 {
		if rec := get(r, "web.example.com", "/split"); rec.Code != http.StatusServiceUnavailable || len(b.hits) != 0 {
			t.Fatalf("missing Secret: %d, plain HTTP hits %v", rec.Code, b.hits)
		}
	}
	ca, pair := backendCert(t)
	sec := &spec.Secret{Meta: spec.Meta{Kind: spec.KindSecret, Name: "tls"}, Spec: spec.SecretSpec{Data: spec.StringMap{"ca": string(ca)}}}
	r.Update(append(o, sec.Object()))
	rt := r.match("web.example.com", "/split")
	for _, p := range []*pool{&rt.pool, rt.canary} {
		tr, ok := p.rt.(*http.Transport)
		if !ok || p.scheme != "https" || tr.TLSClientConfig.ServerName != p.service+".nothing" {
			t.Fatalf("wrong TLS transport for %s", p.service)
		}
		tr.Proxy = func(req *http.Request) (*url.URL, error) {
			if req.Method != http.MethodPost || req.URL.Scheme != "https" || req.URL.Path != "/split" {
				t.Errorf("proxy lookup for %s %s", req.Method, req.URL)
			}
			return nil, nil
		}
		tr.DialContext = func(context.Context, string, string) (net.Conn, error) {
			client, server := net.Pipe()
			go func() {
				defer server.Close()
				conn := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{pair}})
				req, err := http.ReadRequest(bufio.NewReader(conn))
				if err != nil {
					t.Error(err)
					return
				}
				req.Body.Close()
				name := conn.ConnectionState().ServerName
				fmt.Fprintf(conn, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(name), name)
			}()
			return client, nil
		}
	}
	for _, name := range []string{"web.nothing", "preview.nothing"} {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "https://web.example.com/split", nil))
		if rec.Code != http.StatusOK || rec.Body.String() != name {
			t.Fatalf("want TLS name %s, got %d %q", name, rec.Code, rec.Body)
		}
	}
}

func backendCert(t *testing.T) ([]byte, tls.Certificate) {
	t.Helper()
	ca, caKey, err := pki.NewCA("test", 2)
	if err != nil {
		t.Fatal(err)
	}
	key, err := pki.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	csr, err := pki.NewRequest(key, []string{"web.nothing", "preview.nothing"})
	if err != nil {
		t.Fatal(err)
	}
	cert, err := pki.Sign(ca, caKey, csr, 1)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	return ca, pair
}
