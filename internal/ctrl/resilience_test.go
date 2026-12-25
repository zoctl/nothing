package ctrl

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestResilienceCapacityAndIsolation(t *testing.T) {
	s := newSim(t, "a", "b", "c")
	for _, name := range []string{"alpha", "beta"} {
		s.apply(fmt.Sprintf(`kind: Service
name: %s
spec:
  run: {exec: worker}
  resources: {cpu: 400, memory: 64}
`, name))
	}
	s.tick(time.Second)
	// Both services can fit alone on c, but a job already holds some
	// capacity there. The first replacement must count against the next.
	for _, tc := range []struct {
		cpu, memory int
		why         string
	}{
		{1000, 256, "not enough cpu"},
		{2000, 128, "not enough memory"},
	} {
		load := func() *View {
			v, errs := Load(s.st)
			if len(errs) > 0 {
				t.Fatal(errs)
			}
			v.Nodes["c"].Status.CPU, v.Nodes["c"].Status.Memory = tc.cpu, tc.memory
			v.Instances["busy"] = &spec.Instance{
				Meta: spec.Meta{Kind: spec.KindInstance, Name: "busy", Owner: "Job/busy"},
				Spec: spec.InstanceSpec{Node: "c", Desired: spec.DesiredRun, Template: spec.Template{Resources: &spec.Resources{CPU: 300, Memory: 32}}},
			}
			return v
		}
		v := load()
		want := []ServiceLoss{
			{Name: "alpha", Lost: 1, Placed: []string{"c"}},
			{Name: "beta", Lost: 1, Unplaced: 1, Reason: "no node fits: 1 " + tc.why},
		}
		for range 2 {
			if got := SimulateLoss(v, []string{"b", "a"}); !reflect.DeepEqual(got, want) {
				t.Fatalf("loss: %+v, want %+v", got, want)
			}
			if !reflect.DeepEqual(v, load()) {
				t.Fatal("simulation changed the input view")
			}
		}
	}
}

func TestResilienceServiceModes(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(`kind: Service
name: agent
spec: {every: true, run: {exec: agent}}
---
kind: Service
name: db
spec:
  stable: true
  run: {exec: db}
  volumes: [{volume: data, path: /data}]
  rollout: {surge: 0, unavailable: 1}
`)
	s.apply(fmt.Sprintf(svc, 2, "v1"))
	s.tick(time.Second)
	s.tick(time.Second)
	v, errs := Load(s.st)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	v.Now = s.now
	want := []ServiceLoss{
		{Name: "agent", Lost: 1, Ready: 1},
		{Name: "db", Lost: 1, Volumes: []string{"a/data"}, Unplaced: 1, Reason: "stable instances pinned: db-0 on a"},
		{Name: "web", Lost: 1, Ready: 1, Unplaced: 1, Reason: "no node fits: 1 one per node"},
	}
	if got := SimulateLoss(v, []string{"a"}); !reflect.DeepEqual(got, want) {
		t.Fatalf("loss: %+v, want %+v", got, want)
	}
	v.Now = s.now.Add(-time.Second)
	for _, loss := range SimulateLoss(v, []string{"a"}) {
		if loss.Ready != 0 {
			t.Fatalf("counted a future readiness sample: %+v", loss)
		}
	}
}
