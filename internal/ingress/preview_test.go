package ingress

import (
	"net/http"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestPreviewRouting(t *testing.T) {
	r := New(Config{Transport: &backends{}})
	const host = "preview.example.com"
	rt := spec.Route{Meta: spec.Meta{Kind: spec.KindRoute, Name: "preview", UID: 21, PreviewUntil: time.Now().Add(time.Hour)}, Spec: spec.RouteSpec{Host: host, Service: "preview", Port: "http"}}
	in := spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "preview-1", Owner: "Service/preview"}, Spec: spec.InstanceSpec{Desired: spec.DesiredRun, Node: "one", Ports: map[string]int{"http": 21000}}, Status: spec.InstanceStatus{Ready: true, Phase: spec.PhaseRunning}}
	n := spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "one"}, Status: spec.NodeStatus{Ready: true, IP: "10.0.0.1"}}
	check := func(want int) {
		t.Helper()
		r.Update([]*spec.Object{rt.Object(), in.Object(), n.Object()})
		if rec := get(r, host, "/"); rec.Code != want {
			t.Fatalf("want %d got %d: %s", want, rec.Code, rec.Body)
		}
	}
	check(http.StatusServiceUnavailable)
	in.Spec.PreviewUID = 20
	check(http.StatusServiceUnavailable)
	in.Spec.PreviewUID = 21
	check(http.StatusOK)
	rt.PreviewUntil = time.Now().Add(-time.Minute)
	check(http.StatusGone)
	rt.PreviewUntil = time.Time{}
	check(http.StatusServiceUnavailable)
	in.Spec.PreviewUID = 0
	check(http.StatusOK)
}
