package ingress

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

// benchObjs is what an agent's watch holds: 10 nodes, services of three
// instances each, a route per service.
func benchObjs(b *testing.B, services int) []*spec.Object {
	b.Helper()
	var out []*spec.Object
	for i := range 10 {
		out = append(out, (&spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: fmt.Sprintf("node%d", i)},
			Status: spec.NodeStatus{IP: fmt.Sprintf("10.0.0.%d", i+1), Ready: true}}).Object())
	}
	for i := range services {
		svc := fmt.Sprintf("svc%d", i)
		out = append(out, (&spec.Route{Meta: spec.Meta{Kind: spec.KindRoute, Name: svc},
			Spec: spec.RouteSpec{Host: svc + ".example.com", Service: svc}}).Object())
		for j := range 3 {
			in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: fmt.Sprintf("%s-%05d", svc, j), Owner: "Service/" + svc},
				Spec:   spec.InstanceSpec{Node: fmt.Sprintf("node%d", (i+j)%10), Desired: spec.DesiredRun, Ports: map[string]int{"http": 20000 + i*3 + j}},
				Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}}
			in.Spec.Template.Ports = []spec.Port{{Name: "http"}}
			in.Spec.Template.Run.Exec = "local/web -listen :${port.http}"
			out = append(out, in.Object())
		}
	}
	return out
}

// What an ingress node does with every watch.
func BenchmarkUpdate(b *testing.B) {
	objs := benchObjs(b, 100)
	r := New(Config{Transport: okTransport{}})
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		// As a watch brings them: the same objects but the one that changed.
		next := slices.Clone(objs)
		c := *objs[50]
		c.Version = uint64(i)
		next[50] = &c
		r.Update(next)
		objs = next
	}
}

type okTransport struct{}

func (okTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/plain"}}, Body: io.NopCloser(strings.NewReader("ok")), Request: req}, nil
}

type discard struct{ h http.Header }

func (d *discard) Header() http.Header         { return d.h }
func (d *discard) Write(b []byte) (int, error) { return len(b), nil }
func (d *discard) WriteHeader(int)             {}

// One request through the router, without the network.
func BenchmarkServe(b *testing.B) {
	r := New(Config{Transport: okTransport{}})
	r.Update(benchObjs(b, 100))
	req := httptest.NewRequest(http.MethodGet, "http://svc42.example.com/things/1", nil)
	req.Header.Set("User-Agent", "bench")
	b.ReportAllocs()
	for b.Loop() {
		w := &discard{h: http.Header{}}
		r.ServeHTTP(w, req)
	}
}

// The same from many clients at once.
func BenchmarkServeParallel(b *testing.B) {
	r := New(Config{Transport: okTransport{}})
	r.Update(benchObjs(b, 100))
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		req := httptest.NewRequest(http.MethodGet, "http://svc42.example.com/things/1", nil)
		for pb.Next() {
			r.ServeHTTP(&discard{h: http.Header{}}, req)
		}
	})
}
