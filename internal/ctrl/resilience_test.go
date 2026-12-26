package ctrl

import (
	"fmt"
	"math"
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
			if got, spare := SimulateRecovery(v, []string{"b", "a"}); spare != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("spare despite unplaced copies: %+v %+v", got, spare)
			}
			if !reflect.DeepEqual(v, load()) {
				t.Fatal("simulation changed the input view")
			}
		}
	}
}

func TestResilienceSpare(t *testing.T) {
	s := newSim(t, "a", "b", "c", "d", "e", "f")
	s.apply(`kind: Service
name: web
spec:
  run: {exec: web}
  resources: {cpu: 600, memory: 300}
`)
	s.tick(time.Second)
	v, errs := Load(s.st)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	v.Nodes["b"].Status.CPU, v.Nodes["b"].Status.Memory = 1000, 1000
	v.Nodes["c"].Status.CPU, v.Nodes["c"].Status.Memory = 2000, 1000
	v.Nodes["d"].Spec.Drain = true
	v.Nodes["e"].Spec.Unschedulable = true
	v.Nodes["f"].Status.Ready = false
	v.Instances["busy"] = &spec.Instance{Meta: spec.Meta{Name: "busy", Owner: "Job/busy"}, Spec: spec.InstanceSpec{Node: "b", Desired: spec.DesiredStop, Template: spec.Template{Resources: &spec.Resources{CPU: 1, Memory: 400}}}}
	// Include a stopping claim and the new copy, not the lost node or
	// the three unavailable nodes. 2399 / 3000 rounds down to 79%.
	losses, spare := SimulateRecovery(v, []string{"a"})
	if len(losses) != 1 || len(losses[0].Placed) != 1 || spare == nil || *spare != (Spare{CPU: 79, Memory: 65}) {
		t.Fatalf("%+v spare=%+v", losses, spare)
	}
	v.Nodes["c"].Status.Memory = 0
	if _, spare := SimulateRecovery(v, []string{"a"}); spare != nil {
		t.Fatal("accepted missing capacity")
	}
	if _, spare := SimulateRecovery(&View{}, nil); spare != nil {
		t.Fatal("accepted empty inventory")
	}
}

func TestResilienceStorage(t *testing.T) {
	s := newSim(t, "a", "b", "c", "d")
	s.apply(`kind: Service
name: web
spec:
  run: {exec: web}
  resources: {disk: 400, iops: 25}
`)
	s.tick(time.Second)
	v, errs := Load(s.st)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	for _, n := range v.Nodes {
		n.Status.CPU, n.Status.Memory = 1000, 500
	}
	// Only B offers both. C offers no IOPS, and D is draining.
	v.Nodes["b"].Status.Disk, v.Nodes["b"].Status.IOPS = 1000, 100
	v.Nodes["c"].Status.Disk = 500
	v.Nodes["d"].Status.Disk, v.Nodes["d"].Status.IOPS = 5000, 5000
	v.Nodes["d"].Spec.Drain = true
	v.Instances["web-1"] = &spec.Instance{Meta: spec.Meta{Name: "web-1", Owner: "Service/web"}, Spec: spec.InstanceSpec{Node: "a", Desired: spec.DesiredRun}}
	v.Instances["busy"] = &spec.Instance{Meta: spec.Meta{Name: "busy", Owner: "Job/busy"}, Spec: spec.InstanceSpec{Node: "b", Desired: spec.DesiredStop, Template: spec.Template{Resources: &spec.Resources{Disk: 1, IOPS: 75}}}}
	loss, spare := SimulateRecovery(v, []string{"a"})
	if len(loss) != 1 || !reflect.DeepEqual(loss[0].Placed, []string{"b"}) {
		t.Fatalf("replacement: %+v", loss)
	}
	// 1099 / 1500 rounds down. Zero remaining IOPS isn't a missing offer.
	if spare == nil || spare.Disk == nil || *spare.Disk != 73 || spare.IOPS == nil || *spare.IOPS != 0 {
		t.Fatalf("wrong storage after replacement: %+v", spare)
	}
	if _, spare := SimulateRecovery(v, []string{"a", "b"}); spare != nil {
		t.Fatal("passed with no node to take the IOPS reservation")
	}
	delete(v.Instances, "web-1")
	if _, spare := SimulateRecovery(v, []string{"b"}); spare == nil || spare.Disk == nil || *spare.Disk != 100 || spare.IOPS != nil {
		t.Fatalf("independent offers: %+v", spare)
	}
}

func TestResilienceExcessClaims(t *testing.T) {
	v := View{Nodes: map[string]*spec.Node{"a": {Status: spec.NodeStatus{Ready: true, CPU: 1000, Memory: 500}}}, Instances: map[string]*spec.Instance{}}
	for i, cpu := range []int{math.MaxInt, math.MaxInt, 3} {
		v.Instances[fmt.Sprint(i)] = &spec.Instance{Spec: spec.InstanceSpec{Node: "a", Template: spec.Template{Resources: &spec.Resources{CPU: cpu}}}}
	}
	if _, spare := SimulateRecovery(&v, nil); spare == nil || spare.CPU != 0 || spare.Memory != 100 {
		t.Fatalf("overflow: %+v", spare)
	}
}

func TestDomainLoss(t *testing.T) {
	s := newSim(t, "a", "b", "c")
	s.apply(`kind: Service
name: db
spec:
  replicas: 2
  stable: true
  run: {exec: db}
  rollout: {surge: 0, unavailable: 1, minReady: 5s}
---
kind: Service
name: web
spec: {run: {exec: web}}
`)
	s.tick(time.Second)
	s.tick(time.Second)
	v, errs := Load(s.st)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	v.Now = s.now.Add(5 * time.Second)
	check := func(dbRisk bool) {
		t.Helper()
		var want []DomainRisk
		if dbRisk {
			want = append(want, DomainRisk{"Service/db", 0, 1})
		}
		want = append(want, DomainRisk{"Service/web", 0, 1})
		got := v.DomainLoss("name", []string{"a", "b", "c"}, 2)
		if got.Domains != 3 || got.Services != 2 || !reflect.DeepEqual(got.Risks, want) {
			t.Fatalf("got %+v, want risks %v", got, want)
		}
	}
	check(false)
	in := v.Instances["db-1"]
	in.Status.ReadySince = in.Status.ReadySince.Add(time.Nanosecond)
	check(true)
	in.Status.ReadySince = s.now
	in.Spec.Desired = spec.DesiredStop
	check(true)
	in.Spec.Desired = spec.DesiredRun
	check(false)
	*v.Services["db"].Spec.Replicas = 1
	check(true)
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
