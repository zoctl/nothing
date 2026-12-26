package ingress

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestCanaryMetricsValidation(t *testing.T) {
	const valid = `kind: Route
name: split
spec:
  host: web.example.com
  service: web
  canaryService: next
  port: http
  limits: {backendTimeout: 2s}
  canarySteps: [{weight: 20, observe: 2s}, {weight: 100}]
  canaryMetrics: {ingress: [a, b], minRequests: 50, maxErrorPercent: 1, maxP99: 500ms}
`
	if _, err := spec.ParseYAML([]byte(valid)); err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][2]string{
		{"[a, b]", "[]"}, {"[a, b]", "[a, a]"}, {"[a, b]", "[invalid.name]"}, {"50,", "0,"}, {"1, max", "100, max"}, {"1, max", "null, max"},
		{"500ms", "0s"}, {"500ms", "3s"}, {"500ms", "123"}, {"  limits: {backendTimeout: 2s}", ""}, {"observe: 2s", "observe: 1s"},
		{"{weight: 20, observe: 2s}, ", ""}, {"  port:", "  grpc: true\n  port:"}, {"canaryMetrics: {", "canaryMetrics: null\n#"},
	} {
		if _, err := spec.ParseYAML([]byte(strings.Replace(valid, bad[0], bad[1], 1))); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func measuredRoute(t *testing.T) ([]*spec.Object, int, *spec.Route) {
	objs := canaryObjects(t, 50, "")
	i := len(objs) - 2
	rt, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](objs[i])
	if err != nil {
		t.Fatal(err)
	}
	rt.Spec.Limits = &spec.RouteLimits{BackendTimeout: spec.Duration(time.Second)}
	rt.UID, rt.Generation = 3, 1
	rt.Spec.CanaryPercent = 0
	rt.Spec.CanarySteps = []spec.CanaryStep{{Weight: 50, Observe: spec.Duration(time.Minute)}, {Weight: 100}}
	rt.Spec.CanaryMetrics = &spec.CanaryMetrics{Ingress: []string{"a"}, MinRequests: 1, MaxP99: 1}
	rt.Status = spec.RouteStatus{Generation: 1, Phase: "measuring", Weight: 50, MetricTerm: 1, Since: time.Now().UTC(),
		PrimaryBackends: spec.CanarySet([]spec.CanaryBackend{{Name: "web-1", IP: "10.0.0.1", Port: 20000}, {Name: "web-2", IP: "10.0.0.2", Port: 20000}}),
		Backends:        spec.CanarySet([]spec.CanaryBackend{{Name: "preview-1", IP: "10.0.0.1", Port: 21000}})}
	return objs, i, rt
}

func TestCanaryMeters(t *testing.T) {
	objs, i, rt := measuredRoute(t)
	var attempts int
	tr := limitedTransport(func(req *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		if req.URL.Port() == "21000" {
			attempts++
			switch attempts {
			case 1:
				return nil, &netErr{}
			case 2:
				w.WriteHeader(404)
			case 3:
				w.WriteHeader(503)
			case 4:
				return nil, errors.New("transport failed")
			}
		} else {
			w.WriteHeader(500)
		}
		return w.Result(), nil
	})
	r := New(Config{Node: "a", Transport: tr})
	update := func() { objs[i] = rt.Object(); r.Update(objs) }
	update()
	reports := r.CanaryReports()
	if len(reports) != 1 {
		t.Fatal(reports)
	}
	before := reports[0]
	for range 6 {
		get(r, "web.example.com", "/split")
		update()
	}
	after := r.CanaryReports()[0]
	if attempts != 4 || after.Requests != 3 || after.Errors != 2 || after.Slow != 3 || after.Stream != before.Stream || after.Elapsed <= before.Elapsed {
		t.Fatalf("attempts %d report %+v", attempts, after)
	}
	unlisted := New(Config{Node: "b", Transport: tr})
	unlisted.Update(objs)
	if unlisted.CanaryReports() != nil {
		t.Fatal("unlisted ingress reported")
	}
	rt.Status.MetricTerm++
	update()
	next := r.CanaryReports()[0]
	if next.Window == after.Window || next.Stream == after.Stream || next.Requests != 0 {
		t.Fatal(next)
	}
	primary := rt.Status.PrimaryBackends
	rt.Status.PrimaryBackends = "different"
	update()
	if r.CanaryReports() != nil {
		t.Fatal("different primary")
	}
	rt.Status.PrimaryBackends = primary
	update()
	if r.CanaryReports()[0].Stream == next.Stream {
		t.Fatal("stream survived lost pool")
	}
	rt.Status.Backends = "different"
	update()
	if r.CanaryReports() != nil {
		t.Fatal("different canary")
	}
}

func TestCanaryMeterHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		objs, i, rt := measuredRoute(t)
		rt.Spec.CanaryMetrics.MaxP99 = spec.Duration(500 * time.Millisecond)
		objs[i] = rt.Object()
		reader, writer := io.Pipe()
		defer writer.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		r := New(Config{Node: "a", Transport: limitedTransport(func(req *http.Request) (*http.Response, error) {
			if req.URL.Port() != "21000" {
				return okTransport{}.RoundTrip(req)
			}
			calls++
			switch calls {
			case 1:
				cancel()
			case 2: // wait for backend timeout
			case 3:
				time.Sleep(500 * time.Millisecond)
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: reader}, nil
			}
			<-req.Context().Done()
			return nil, req.Context().Err()
		})})
		r.Update(objs)
		get(r, limitedHost, "/split")
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "GET", "http://web.example.com/split", nil))
		if p := r.CanaryReports()[0]; p.Requests != 0 {
			t.Fatalf("counted client cancellation: %+v", p)
		}
		get(r, limitedHost, "/split")
		if w := get(r, limitedHost, "/split"); w.Code != 504 {
			t.Fatal(w.Code)
		}
		get(r, limitedHost, "/split")
		done := make(chan struct{})
		go func() { defer close(done); get(r, limitedHost, "/split") }()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if p := r.CanaryReports()[0]; p.Requests != 2 || p.Errors != 1 || p.Slow != 1 {
			t.Fatalf("before stream ended: %+v", p)
		}
		writer.Close()
		<-done
		if p := r.CanaryReports()[0]; p.Requests != 2 || p.Errors != 1 || p.Slow != 1 {
			t.Fatalf("after stream ended: %+v", p)
		}
	})
}
