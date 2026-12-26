package ctrl

import (
	"maps"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestPreemption(t *testing.T) {
	const settings = "  replicas: 2\n  minAvailable: 1\n  preemptible: true\n"
	for _, bad := range []string{priorityService("cache", "normal") + settings, priorityService("cache", "low") + "  preemptible: true\n", priorityService("cache", "low") + settings + "  stable: true\n"} {
		if _, err := spec.ParseYAML([]byte(bad)); err == nil {
			t.Fatal("accepted unsafe preemptible Service")
		}
	}
	s := newSim(t, "a", "b")
	s.apply(priorityService("cache", "low") + settings)
	s.tick(time.Second)
	s.tick(time.Second)
	s.apply(priorityService("web", "high"))
	s.tick(time.Second)
	victim := s.instances("Service/cache")[0]
	load := func() *View {
		v, _ := Load(s.st)
		v.Now, v.TTL, v.LeaderSince, v.Seen = s.now, time.Minute, s.now.Add(-time.Minute), maps.Clone(s.seen)
		return v
	}
	for name, change := range map[string]func(*View){
		"opt out":      func(v *View) { v.Services["cache"].Spec.Preemptible = false },
		"floor":        func(v *View) { v.Services["cache"].Spec.MinAvailable = 2 },
		"stale":        func(v *View) { v.Seen[victim.Spec.Node] = v.LeaderSince },
		"revoked":      func(v *View) { v.WorkerGrants = map[string]WorkerGrant{victim.Spec.Node: {}} },
		"control down": func(v *View) { v.Nodes[victim.Spec.Node].Status.Version = "supervisor-only" },
		"guard":        func(v *View) { v.Services["web"].Status.Guard.UID = 1 },
		"canary": func(v *View) {
			v.Routes["gate"] = &spec.Route{Spec: spec.RouteSpec{Service: "web", CanaryService: "candidate"}}
		},
		"drain":        func(v *View) { v.Nodes[victim.Spec.Node].Spec.Drain = true },
		"minReady":     func(v *View) { v.Instances[victim.Name].Status.ReadySince = time.Time{} },
		"role":         func(v *View) { v.Instances[victim.Name].Status.Roles = []string{"primary"} },
		"preview":      func(v *View) { v.Services["web"].PreviewUntil = v.Now.Add(time.Hour) },
		"too big":      func(v *View) { v.Services["web"].Spec.Placement.Nodes = spec.Selector{"name": "other"} },
		"already fits": func(v *View) { v.Services["web"].Spec.Ports = nil },
		"earlier high": func(v *View) { other := *v.Services["web"]; other.Name = "api"; v.Services["api"] = &other },
		"maintenance":  func(v *View) { v.Jobs["patch"] = &spec.Job{Spec: spec.JobSpec{Maintenance: &spec.Maintenance{}}} },
	} {
		v := load()
		change(v)
		if _, ops, err := v.PlanPreemption("web", victim.Name); err == nil || len(ops) > 0 {
			t.Errorf("allowed %s", name)
		}
	}
	v := load()
	plan, ops, err := v.PlanPreemption("web", victim.Name)
	if err != nil || plan.Remaining != 1 || plan.Node != victim.Spec.Node || len(ops) != 2 || !live(v.Instances[victim.Name]) {
		t.Fatal(plan, err)
	}
	s.write(ops...)
	v = load()
	if node, _, _ := v.place("Service/web", &v.Services["web"].Spec.Template); node != "" {
		t.Fatal("freed resources before stop report")
	}
	s.tick(time.Second)
	if nodesOf(s.instances("Service/web")) != plan.Node || len(s.instances("Service/cache")) != 1 {
		t.Fatal("wrong placement after stop")
	}
}
