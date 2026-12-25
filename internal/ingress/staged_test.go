package ingress

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestCanaryStepsValidation(t *testing.T) {
	for _, invalid := range []string{
		"[]", "null", "[{weight: 10, observe: 1m}]", "[{weight: 0, observe: 1m}, {weight: 100}]",
		"[{weight: 101}]", "[{weight: 5}, {weight: 100}]", "[{weight: 5, observe: 1m}, {weight: 5, observe: 1m}, {weight: 100}]",
		"[{weight: 100, observe: 1m}]", "[{weight: 100}], canaryPercent: 5", "[{weight: 100}], canaryPercent: 0",
		"[{weight: 100, manual: null}]",
	} {
		doc := fmt.Sprintf("kind: Route\nname: test\nspec: {host: web.example.com, service: web, port: http, canaryService: preview, canarySteps: %s}", invalid)
		if _, err := spec.ParseYAML([]byte(doc)); err == nil {
			t.Errorf("accepted %s", invalid)
		}
	}
}

func TestCanaryStagedTraffic(t *testing.T) {
	objs := canaryObjects(t, 25, "")
	index := len(objs) - 2
	route, _ := spec.Decode[spec.RouteSpec, spec.RouteStatus](objs[index])
	route.Generation = 2
	route.Spec.CanaryPercent = 0
	route.Spec.CanarySteps = []spec.CanaryStep{{Weight: 25, Observe: spec.Duration(time.Minute)}, {Weight: 100}}
	in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](objs[index+1])
	in.UID = 10
	in.Status.ReadySince = time.Now().UTC()
	r := New(Config{Transport: &backends{}})
	check := func(want int) {
		t.Helper()
		objs[index], objs[index+1] = route.Object(), in.Object()
		r.Update(objs)
		got := 0
		for range 100 {
			rec := get(r, "web.example.com", "/split/x")
			if rec.Code != 200 {
				t.Fatal(rec.Code)
			}
			if strings.Contains(rec.Body.String(), ":21000 ") {
				got++
			}
		}
		if got != want {
			t.Fatalf("got %d want %d", got, want)
		}
	}
	check(0)
	route.Status = spec.RouteStatus{Generation: 1, Phase: "observing", Weight: 25, Backends: spec.CanarySet([]spec.CanaryBackend{{Name: in.Name, UID: 10, ReadySince: in.Status.ReadySince, IP: "10.0.0.1", Port: 21000}})}
	check(0)
	route.Status.Generation = 2
	check(25)
	route.Spec.CanarySteps[1].Manual = true
	route.Status.Phase = "gated"
	route.Status.Awaiting = 100
	check(25)
	route.Status.Weight = 100
	check(0)
	route.Status.Phase = "promoted"
	check(100)
	in.UID++
	check(0)
	in.UID--
	in.Status.ReadySince = in.Status.ReadySince.Add(time.Second)
	check(0)
	in.Status.ReadySince = in.Status.ReadySince.Add(-time.Second)
	route.Status.Phase = "rolledBack"
	check(0)
}
