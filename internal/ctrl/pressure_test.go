package ctrl

import (
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestPressurePlacement(t *testing.T) {
	s := newSim(t, "a", "b")
	report := func(name, disk string) {
		t.Helper()
		v, _ := Load(s.st)
		n := v.Nodes[name]
		n.Status.Pressure = map[string]string{"diskPressure": disk, "memoryPressure": "clear", "cpuPressure": "high"}
		s.write(store.Put(n.Object()))
	}
	report("a", "high")
	s.apply(`kind: Service
name: web
spec:
  placement: {prefer: {name: a}, avoid: [memoryPressure, diskPressure]}
  run: {exec: web}
---
kind: Job
name: build
spec:
  placement: {avoid: [diskPressure]}
  run: {exec: build}
---
kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 5
  aws: {region: us-west-1, group: workers, secret: aws}
`)
	s.tick(time.Second)
	if s.pool("cloud").Status.Desired != 0 || len(s.instances("Service/web")) != 0 || len(s.instances("Job/build")) != 0 {
		t.Fatal("high or unreported pressure admitted work or triggered growth")
	}
	v, _ := Load(s.st)
	tmpl := &v.Services["web"].Spec.Template
	fits := v.ExplainPlacement("Service/web", tmpl, false)
	if len(fits) != 2 || fits[0].Rejected != "diskPressure high" || fits[1].Rejected != "memoryPressure unknown" || fits[0].Hint == "" || fits[1].Hint == "" {
		t.Fatalf("fits: %+v", fits)
	}
	if got, _, _ := v.place("Job/plain", &spec.Template{}); got != "a" {
		t.Fatalf("default placement: %q", got)
	}
	report("b", "clear")
	s.tick(time.Second)
	for _, owner := range []string{"Service/web", "Job/build"} {
		if got := nodesOf(s.instances(owner)); got != "b" {
			t.Fatalf("%s on %q", owner, got)
		}
	}
	id := s.instances("Service/web")[0].UID
	report("b", "high")
	s.tick(moveSettle)
	if ins := s.instances("Service/web"); len(ins) != 1 || ins[0].UID != id || !ins[0].Status.Ready {
		t.Fatal("pressure moved or stopped running copy")
	}
	v, _ = Load(s.st)
	v.Now = s.now
	if lost := SimulateLoss(v, []string{"b"}); len(lost) != 1 || lost[0].Unplaced != 1 || !strings.Contains(lost[0].Reason, "diskPressure high") {
		t.Fatalf("loss: %+v", lost)
	}
}

func TestPressureStopToMakeRoom(t *testing.T) {
	s := newSim(t, "a")
	s.apply(`kind: Service
name: web
spec:
  placement: {spread: node, avoid: [cpuPressure]}
  run: {exec: web}
`)
	v, _ := Load(s.st)
	v.defaults()
	n := v.Nodes["a"]
	n.Status.Pressure = map[string]string{"cpuPressure": "high"}
	in := &spec.Instance{}
	in.Name, in.Owner, in.Spec.Node, in.Spec.Desired = "web-a", "Service/web", "a", spec.DesiredRun
	v.Instances[in.Name] = in
	if i := v.inTheWay(v.Services["web"], []*spec.Instance{in}); i != -1 || len(v.PlacementNodes) != 0 {
		t.Fatal("stopping would not clear pressure")
	}
	n.Status.Pressure["cpuPressure"] = "clear"
	if i := v.inTheWay(v.Services["web"], []*spec.Instance{in}); i != 0 || v.PlacementNodes["a"] != n.Version {
		t.Fatal("stop did not pin destination")
	}
}

func TestPressureValidation(t *testing.T) {
	for _, kind := range []string{"Service", "Job"} {
		for _, fields := range []string{"placement: {avoid: null}", "placement: {avoid: []}", "placement: {avoid: [disk]}", "placement: {avoid: [cpuPressure, cpuPressure]}", "every: true, placement: {avoid: [ioPressure]}", "stable: true, placement: {avoid: [memoryPressure]}"} {
			if kind == "Job" && strings.HasPrefix(fields, "stable") {
				continue
			}
			data := `{kind: ` + kind + `, name: test, spec: {run: {exec: test}, ` + fields + `}}`
			if _, err := spec.ParseYAML([]byte(data)); err == nil || !strings.Contains(err.Error(), "placement.avoid") {
				t.Errorf("%s: %v", data, err)
			}
		}
	}
}
