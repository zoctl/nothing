package ctrl

import (
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestAffinityPlacement(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(`kind: Service
name: cache
spec:
  placement: {nodes: {name: b}}
  run: {exec: cache}
---
kind: Service
name: web
spec:
  placement: {affinity: {service: cache, mode: near}}
  run: {exec: web}
---
kind: Job
name: warm
spec:
  placement: {affinity: {service: cache, mode: near}}
  run: {exec: warm}
`)
	// Both see the cache placement in the same pass, before it reports ready.
	s.tick(time.Second)
	for _, owner := range []string{"Service/web", "Job/warm"} {
		if got := nodesOf(s.instances(owner)); got != "b" {
			t.Fatalf("%s on %s", owner, got)
		}
	}
	s.tick(time.Second)
	s.tick(moveSettle)
	if got := nodesOf(s.instances("Service/web")); got != "b" {
		t.Fatalf("load balancing undid affinity: %s", got)
	}
	v, errs := Load(s.st)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	tmpl := &v.Services["web"].Spec.Template
	// A second replica still spreads. A decline in preference isn't a rejection.
	fits := v.ExplainPlacement("Service/web", tmpl, false)
	if len(fits) != 2 || fits[0].Rank != 1 || fits[0].Hint != "near Service/cache: preference unmet" || fits[1].Rank != 2 || fits[1].Hint != "near Service/cache: preference met" {
		t.Fatalf("second replica: %+v", fits)
	}
}

func TestAffinityRanking(t *testing.T) {
	s := newSim(t, "a", "b")
	v, _ := Load(s.st)
	v.Nodes["a"].Status.CPU = 1000
	v.Nodes["b"].Status.CPU = 500
	cache := &spec.Instance{Meta: spec.Meta{Owner: "Service/cache"}, Spec: spec.InstanceSpec{Node: "b", Desired: spec.DesiredRun}}
	v.Instances["cache"] = cache
	a := &spec.ServiceAffinity{Service: "cache", Mode: "near"}
	tmpl := &spec.Template{Placement: spec.Placement{Affinity: a, Strategy: "balanced"}, Resources: &spec.Resources{CPU: 250}}
	check := func(want string) {
		t.Helper()
		if got, _, why := v.place("Job/build", tmpl); got != want {
			t.Fatalf("got %q (%s), want %q", got, why, want)
		}
	}
	check("b") // near wins over lower utilization
	tmpl.Placement.Prefer = spec.Selector{"name": "a"}
	check("a")
	tmpl.Placement.Prefer = nil
	tmpl.Resources.CPU = 501
	check("a") // capacity still required
	tmpl.Resources.CPU = 250
	cache.Spec.Desired = spec.DesiredStop
	check("a")
	cache.Spec.Desired, cache.Status.Phase = spec.DesiredRun, spec.PhaseFailed
	check("a")
	cache.Status.Phase, cache.Owner = spec.PhaseRunning, "Job/cache"
	check("a")
	cache.Owner = "Service/cache"
	tmpl.Placement.Strategy = "binpack"
	a.Mode = "avoid"
	check("a") // avoid wins over higher utilization
	v.Nodes["a"].Spec.Unschedulable = true
	check("b") // no hard exclusion
}

func TestAffinityLoss(t *testing.T) {
	s := newSim(t, "lost")
	s.apply(`kind: Service
name: web
spec:
  placement: {affinity: {service: cache, mode: near}}
  run: {exec: web}
`)
	s.tick(time.Second) // missing target doesn't block placement
	s.node("a", nil)
	s.node("b", nil)
	s.apply(`kind: Service
name: cache
spec:
  placement: {nodes: {name: b}}
  run: {exec: cache}
`)
	s.tick(time.Second)
	s.tick(moveSettle)
	v, errs := Load(s.st)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	v.Now = s.now
	got := SimulateLoss(v, []string{"lost"})
	if len(got) != 1 || got[0].Name != "web" || strings.Join(got[0].Placed, ",") != "b" {
		t.Fatalf("lost: %+v", got)
	}
}

func TestAffinityValidation(t *testing.T) {
	for _, fields := range []string{
		`placement: {affinity: {service: web, mode: near}}`,
		`placement: {affinity: {service: Bad, mode: avoid}}`,
		`placement: {affinity: {mode: near}}`,
		`placement: {affinity: {service: db}}`,
		`placement: {affinity: {service: db, mode: require}}`,
		`every: true, placement: {affinity: {service: db, mode: near}}`,
	} {
		for _, kind := range []string{"Service", "Job"} {
			doc := `{kind: ` + kind + `, name: web, spec: {run: {exec: x}, ` + fields + `}}`
			_, err := spec.ParseYAML([]byte(doc))
			if kind == "Job" && strings.Contains(fields, "service: web") {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "placement.affinity") {
				t.Errorf("%s: %v", doc, err)
			}
		}
	}
}
