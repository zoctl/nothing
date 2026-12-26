package ctrl

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestWorkerPlacement(t *testing.T) {
	s := newSim(t, "a")
	s.apply(`
kind: Service
name: app
spec: {run: {exec: app}}
---
kind: Service
name: daemon
spec: {every: true, run: {exec: daemon}}
---
kind: Service
name: db
spec: {stable: true, run: {exec: db}, rollout: {surge: 0, unavailable: 1}}
---
kind: Job
name: build
spec: {run: {exec: build}}
---
kind: Job
name: sweep
spec: {every: true, run: {exec: sweep}}`)
	v, _ := Load(s.st)
	v.Now, v.Seen, v.LeaderSince = s.now, s.seen, s.now.Add(-time.Second)
	v.WorkerGrants = map[string]WorkerGrant{"a": {}}
	for _, grant := range []WorkerGrant{{}, {Expires: s.now, Confirmed: true}, {Expires: s.now.Add(time.Minute)}} {
		v.WorkerGrants["a"] = grant
		Run(v)
		if len(v.Instances) != 0 || len(v.PlacementNodes) != 0 || !v.Nodes["a"].Status.Ready {
			t.Fatal("used a missing, expired or unconfirmed credential, or marked the node down")
		}
	}
	valid := WorkerGrant{Expires: s.now.Add(time.Minute), Confirmed: true}
	v.WorkerGrants["a"] = valid
	Run(v)
	if len(v.Instances) != 5 || v.PlacementNodes["a"] == 0 {
		t.Fatal("expected all five assignments with the node version pinned")
	}
	v.WorkerGrants["a"] = WorkerGrant{}
	Run(v)
	for _, in := range v.Instances {
		if !live(in) {
			t.Fatal("revocation stopped an existing assignment")
		}
	}
	db := v.Instances["db-0"]
	db.Status.Phase = spec.PhaseFailed
	Run(v)
	if db.Status.Phase != spec.PhaseFailed || len(v.PlacementNodes) != 0 {
		t.Fatal("restarted a stable ordinal on a revoked worker")
	}
	v.WorkerGrants["a"] = valid
	Run(v)
	if db.Status.Phase != spec.PhasePending || v.PlacementNodes["a"] == 0 {
		t.Fatal("missing guarded restart")
	}
}

// A dynamic port never lands on a static one of the same instance, and
// two instances on a node never share one.
func TestPortsDontClash(t *testing.T) {
	s := newSim(t, "n1")
	s.apply(`
kind: Service
name: web
spec:
  replicas: 2
  run: {exec: x}
  ports: [a, {name: b, port: 20000}, c]
`)
	s.tick(time.Second)
	live := s.instances("Service/web")
	if len(live) != 1 {
		t.Fatalf("%d instances; the static port fits once per node", len(live))
	}
	seen := map[int]string{}
	for name, p := range live[0].Spec.Ports {
		if other, ok := seen[p]; ok {
			t.Fatalf("ports %s and %s are both %d", name, other, p)
		}
		seen[p] = name
	}
	if live[0].Spec.Ports["b"] != 20000 {
		t.Fatalf("ports %v", live[0].Spec.Ports)
	}
}

// With the dynamic range used up a node takes no more, instead of handing
// out a port past the range, twice.
func TestPortsRunOut(t *testing.T) {
	s := newSim(t, "n1")
	v, _ := Load(s.st)
	n := v.Nodes["n1"]
	hog := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "hog"},
		Spec:   spec.InstanceSpec{Node: "n1", Desired: spec.DesiredRun, Ports: map[string]int{}},
		Status: spec.InstanceStatus{Phase: spec.PhaseRunning}}
	for p := PortMin; p < PortMax; p++ {
		hog.Spec.Ports[strconv.Itoa(p)] = p
	}
	v.Instances["hog"] = hog
	one := &spec.Template{Ports: []spec.Port{{Name: "a"}}}
	two := &spec.Template{Ports: []spec.Port{{Name: "a"}, {Name: "b"}}}
	if why := v.fits(n, one); why != "" {
		t.Fatalf("one port left, yet: %s", why)
	}
	if got := v.ports("n1", one); got["a"] != PortMax {
		t.Fatalf("ports %v", got)
	}
	if why := v.fits(n, two); !strings.Contains(why, "ports") {
		t.Fatalf("two ports with one left: %q", why)
	}
}

func TestFailureDomainPlacement(t *testing.T) {
	s := newSim(t, "missing")
	s.node("empty", map[string]string{"rack": ""})
	s.node("a", map[string]string{"rack": "east"})
	s.node("b", map[string]string{"rack": "east"})
	s.node("c", map[string]string{"rack": "west"})
	s.apply(`kind: Service
name: web
spec:
  replicas: 3
  placement: {failureDomain: rack, prefer: {rack: east}}
  run: {exec: web}
---
kind: Service
name: worker
spec:
  placement: {failureDomain: rack, nodes: {name: b}}
  run: {exec: worker}
`)
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "a,c" {
		t.Fatalf("web on %s, want a,c", got)
	}
	if got := nodesOf(s.instances("Service/worker")); got != "b" {
		t.Fatalf("another service couldn't share the east rack: %s", got)
	}
	want := "no node fits: 1 failure domain rack=west already in use, 2 failure domain rack=east already in use, 2 missing failure domain label rack"
	if got := s.service("web").Status.Message; got != want {
		t.Fatalf("message %q, want %q", got, want)
	}
	s.node("d", map[string]string{"rack": "north"})
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "a,c,d" {
		t.Fatalf("web on %s after a third rack joined", got)
	}
}

func TestFailureDomainsIndependent(t *testing.T) {
	s := newSim(t)
	s.node("a", map[string]string{"rack": "one", "feed": "two"})
	s.node("b", map[string]string{"rack": "one", "feed": "three"})
	s.node("c", map[string]string{"rack": "three", "feed": "two"})
	s.node("d", map[string]string{"rack": "three"})
	// The same value on another dimension is not a conflict.
	s.node("e", map[string]string{"rack": "two", "feed": "one"})
	s.apply(`kind: Service
name: web
spec:
  replicas: 2
  placement: {failureDomains: [rack, feed]}
  run: {exec: web}
`)
	s.tick(time.Second)
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "a,e" {
		t.Fatalf("placed on %s", got)
	}
	v, errs := Load(s.st)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	v.Now = s.now
	fits := v.ExplainPlacement("Service/web", &v.Services["web"].Spec.Template, false)
	if len(fits) != 5 || !strings.Contains(fits[1].Rejected, "rack=one") || !strings.Contains(fits[2].Rejected, "feed=two") || fits[3].Rejected != "missing failure domain label feed" {
		t.Fatalf("fits: %+v", fits)
	}
	loss := SimulateLoss(v, []string{"e"})
	if len(loss) != 1 || loss[0].Unplaced != 1 || !strings.Contains(loss[0].Reason, "feed=two") {
		t.Fatalf("loss: %+v", loss)
	}
}
func TestFailureDomainLoss(t *testing.T) {
	s := newSim(t, "missing")
	for name, zone := range map[string]string{"a": "1", "b": "2", "c": "3", "d": "1", "e": "1", "f": "3"} {
		s.node(name, map[string]string{"zone": zone})
	}
	s.apply(`kind: Service
name: web
spec:
  replicas: 3
  placement: {failureDomain: zone, spread: node}
  run: {exec: web}
`)
	s.tick(time.Second)
	s.tick(time.Second)
	v, errs := Load(s.st)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	// Zone 1 is free after losing a. The first replacement takes it,
	// leaving only duplicates of its zone and the survivor's zone.
	v.Now = s.now
	got := SimulateLoss(v, []string{"a", "b"})
	want := "no node fits: 1 failure domain zone=1 already in use, 1 failure domain zone=3 already in use, 1 missing failure domain label zone, 2 one per node"
	if len(got) != 1 || got[0].Ready != 1 || strings.Join(got[0].Placed, ",") != "d" || got[0].Unplaced != 1 || got[0].Reason != want {
		t.Fatalf("loss: %+v", got)
	}
}

func TestFailureDomainRebalance(t *testing.T) {
	s := newSim(t)
	s.node("a", map[string]string{"zone": "1"})
	s.node("b", map[string]string{"zone": "2"})
	s.apply(`kind: Service
name: web
spec:
  replicas: 2
  placement: {failureDomain: zone}
  run: {exec: web}
---
kind: Service
name: pinned
spec:
  placement: {nodes: {name: a}}
  run: {exec: pinned}
`)
	s.tick(time.Second)
	s.tick(time.Second)
	// Moving off the busier a would put both replicas in zone 2.
	s.node("c", map[string]string{"zone": "2"})
	s.since("c")
	s.tick(moveSettle)
	if got := nodesOf(s.instances("Service/web")); got != "b,a" {
		t.Fatalf("rebalance changed placement: %s", got)
	}
}

func TestFailureDomainValidation(t *testing.T) {
	for _, doc := range []string{
		`{kind: Service, name: web, spec: {run: {exec: x}, placement: {failureDomain: "zone=a"}}}`,
		`{kind: Service, name: web, spec: {run: {exec: x}, every: true, placement: {failureDomain: zone}}}`,
		`{kind: Job, name: backup, spec: {run: {exec: x}, every: true, placement: {failureDomain: zone}}}`,
		`{kind: Service, name: web, spec: {run: {exec: x}, placement: {failureDomains: []}}}`,
		`{kind: Service, name: web, spec: {run: {exec: x}, placement: {failureDomains: [rack, rack]}}}`,
		`{kind: Service, name: web, spec: {run: {exec: x}, placement: {failureDomains: [rack, 'bad label']}}}`,
		`{kind: Service, name: web, spec: {run: {exec: x}, placement: {failureDomains: [a,b,c,d,e,f,g,h,i]}}}`,
		`{kind: Service, name: web, spec: {run: {exec: x}, placement: {failureDomain: rack, failureDomains: [feed]}}}`,
		`{kind: Service, name: web, spec: {run: {exec: x}, stable: true, placement: {failureDomains: [rack, feed]}}}`,
		`{kind: Job, name: backup, spec: {run: {exec: x}, every: true, placement: {failureDomains: [rack, feed]}}}`,
	} {
		if _, err := spec.ParseYAML([]byte(doc)); err == nil || !strings.Contains(err.Error(), "placement.failureDomain") {
			t.Errorf("%s: got %v, want placement.failureDomain error", doc, err)
		}
	}
}

func TestPlacementStrategy(t *testing.T) {
	s := newSim(t, "a", "b")
	v, _ := Load(s.st)
	a, b := &v.Nodes["a"].Status, &v.Nodes["b"].Status
	a.CPU, a.Memory = 4000, 1000
	b.CPU, b.Memory = 1000, 4000
	v.Instances["other"] = &spec.Instance{Meta: spec.Meta{Owner: "Service/other"},
		Spec: spec.InstanceSpec{Node: "a", Desired: spec.DesiredRun,
			Template: spec.Template{Resources: &spec.Resources{CPU: 600, Memory: 100}}}}

	// Adding 400 millicores puts a at 25% and b at 40%, even though b
	// starts empty. Adding 300 MiB as well brings a up to 40% too.
	cpu := &spec.Resources{CPU: 400}
	both := &spec.Resources{CPU: 400, Memory: 300}
	check := func(strategy string, r *spec.Resources, want string) {
		t.Helper()
		tmpl := &spec.Template{Resources: r, Placement: spec.Placement{Strategy: strategy}}
		if got, _, why := v.place("Service/web", tmpl); got != want {
			t.Errorf("strategy %q, resources %+v: got %q (%s), want %q", strategy, r, got, why, want)
		}
	}
	check("", cpu, "b")
	check("balanced", cpu, "a")
	check("binpack", cpu, "b")
	check("balanced", &spec.Resources{Memory: 300}, "b")
	check("binpack", &spec.Resources{Memory: 300}, "a")
	check("binpack", &spec.Resources{Memory: 901}, "b") // a doesn't fit
	check("binpack", nil, "b")
	check("balanced", &spec.Resources{Limit: &spec.Limit{CPU: 400}}, "b")
	check("balanced", both, "b") // tied, fewer instances
	check("binpack", both, "b")

	// An instance without reservations counts only towards the tie-break.
	v.Instances["empty"] = &spec.Instance{Spec: spec.InstanceSpec{Node: "b", Desired: spec.DesiredRun}}
	check("balanced", both, "a") // tied on counts too, by name
	check("binpack", both, "a")
	b.CPU = 0
	check("binpack", cpu, "a") // known capacity first
	a.CPU, b.CPU = 0, 1000
	check("balanced", cpu, "b")
	b.CPU = 0
	check("balanced", cpu, "a") // still eligible
}

func TestPlacementStrategyPriority(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(`kind: Service
name: web
spec:
  run: {exec: web}
  resources: {cpu: 500}
  placement: {strategy: binpack, prefer: {name: b}}
`)
	v, _ := Load(s.st)
	v.Nodes["a"].Status.CPU = 500
	v.Nodes["b"].Status.CPU = 2000
	tmpl := &v.Services["web"].Spec.Template
	if got, _, why := v.place("Service/web", tmpl); got != "b" {
		t.Fatalf("binpack overrode prefer: %q (%s)", got, why)
	}
	v.Instances["first"] = &spec.Instance{Meta: spec.Meta{Owner: "Service/web"},
		Spec: spec.InstanceSpec{Node: "b", Desired: spec.DesiredRun, Template: *tmpl}}
	tmpl.Placement.Strategy = "balanced"
	if got, _, why := v.place("Service/web", tmpl); got != "a" {
		t.Fatalf("balanced overrode sibling spread: %q (%s)", got, why)
	}
	tmpl.Placement.Spread = "node"
	if got, _, why := v.placeExcept("Service/web", tmpl, map[string]bool{"a": true}); got != "" || !strings.Contains(why, "one per node") {
		t.Fatalf("spread and maintenance: %q (%s)", got, why)
	}
}

func TestPlacementStrategyValidation(t *testing.T) {
	doc := `kind: Job
name: backup
spec:
  run: {exec: backup}
  placement: {strategy: STRATEGY}`
	for _, strategy := range []string{"balanced", "binpack", "unknown"} {
		_, err := spec.ParseYAML([]byte(strings.ReplaceAll(doc, "STRATEGY", strategy)))
		if strategy == "unknown" {
			if err == nil || !strings.Contains(err.Error(), "placement.strategy") {
				t.Errorf("got %v, want placement.strategy error", err)
			}
		} else if err != nil {
			t.Errorf("strategy %q: %v", strategy, err)
		}
	}
}
