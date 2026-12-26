package ctrl

import (
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const moveService = `kind: Service
name: web
spec:
  run: {exec: web}
  ports: ["http:8080"]
  minAvailable: 1
  rollout: {minReady: 10s}
  placement: {strategy: balanced, avoid: [cpuPressure]}
  resources: {cpu: 600}
  rebalance: {minGain: 30}
`

func moveNode(s *sim, name string, cpu int, pressure string) {
	v, _ := Load(s.st)
	n := v.Nodes[name]
	n.Status.CPU = cpu
	n.Status.Pressure = map[string]string{"cpuPressure": pressure}
	s.write(store.Put(n.Object()))
}

// One replica on a reserves 60%. On b it would reserve 30%, an exact
// threshold gain, even though the instance counts differ by only one.
func moveSim(t *testing.T, doc string) *sim {
	t.Helper()
	s := newSim(t, "a")
	moveNode(s, "a", 1000, "clear")
	s.apply(doc)
	s.tick(time.Second)
	s.tick(time.Second)
	s.tick(10 * time.Second)
	if !spec.RolloutReady(s.service("web")) {
		t.Fatal("initial copy not ready")
	}
	s.node("b", nil)
	s.since("b")
	moveNode(s, "b", 2000, "clear")
	return s
}

func TestResourceRebalance(t *testing.T) {
	s := moveSim(t, moveService)
	original := s.instances("Service/web")[0]
	s.tick(moveSettle - time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "a" {
		t.Fatalf("moved before b settled: %s", got)
	}
	s.tick(time.Second)
	st := s.service("web").Status
	if st.MovingFrom != original.Name || st.Moving == "" || st.Moved != s.now || st.Ready != 1 || st.Replicas != 2 {
		t.Fatalf("surge: %+v", st)
	}
	// Forget all in-memory state during the surge.
	s.cache = Cache{}
	s.tick(time.Second)
	s.tick(9 * time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "a,b" {
		t.Fatalf("stopped before minReady: %s", got)
	}
	s.tick(time.Second)
	ins := s.instances("Service/web")
	if len(ins) != 1 || ins[0].Name != st.Moving || ins[0].Spec.Node != "b" || !spec.RolloutReady(s.service("web")) {
		t.Fatalf("didn't retire recorded source: %s %+v", nodesOf(ins), s.service("web").Status)
	}
	s.tick(moveEvery)
	s.tick(moveEvery)
	if svc := s.service("web"); svc.Status.Moving != "" || svc.Status.MovingFrom != "" || !svc.Status.Moved.Equal(st.Moved) || nodesOf(s.instances("Service/web")) != "b" {
		t.Fatalf("not at rest: %+v", svc.Status)
	}
}

// A has the same instance count as C and B. Only A is heavily reserved.
// Avoid static ports here: a move to C would fit, but hurt replica spread.
func TestResourceMoveSpread(t *testing.T) {
	s := newSim(t, "a", "c")
	moveNode(s, "a", 1000, "clear")
	moveNode(s, "c", 6000, "clear")
	s.apply(strings.Replace(moveService, `ports: ["http:8080"]`, "replicas: 2", 1))
	s.tick(time.Second)
	s.tick(time.Second)
	s.tick(10 * time.Second)
	s.tick(moveSettle)
	if got := nodesOf(s.instances("Service/web")); got != "c,a" {
		t.Fatalf("worsened spread: %s", got)
	}
	s.apply(`kind: Service
name: fixed
spec:
  run: {exec: fixed}
  resources: {cpu: 300}
  placement: {nodes: {name: b}}
`)
	s.tick(time.Second)
	s.node("b", nil)
	moveNode(s, "b", 3000, "clear")
	s.tick(time.Second)
	s.tick(time.Second)
	s.tick(moveSettle)
	st := s.service("web").Status
	v, _ := Load(s.st)
	if st.MovingFrom == "" || v.Instances[st.MovingFrom].Spec.Node != "a" || v.Instances[st.Moving].Spec.Node != "b" {
		t.Fatalf("wrong pair: %+v", st)
	}
	s.tick(time.Second)
	s.tick(10 * time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "c,b" {
		t.Fatalf("retired wrong copy: %s", got)
	}
}

func TestResourceMoveWhenHigh(t *testing.T) {
	doc := strings.Replace(moveService, "minGain: 30", "minGain: 30, whenHigh: cpuPressure", 1)
	for _, state := range []string{"high", "clear", "unknown", "missing"} {
		t.Run(state, func(t *testing.T) {
			s := moveSim(t, doc)
			s.tick(moveSettle)
			if s.service("web").Status.Moving != "" {
				t.Fatal("moved for reservation gain alone")
			}
			moveNode(s, "a", 1000, "unknown")
			s.tick(time.Second)
			if s.service("web").Status.Moving != "" {
				t.Fatal("moved without a pressure reading")
			}
			moveNode(s, "a", 1000, "high")
			moveNode(s, "b", 1500, "clear")
			s.tick(time.Second)
			if s.service("web").Status.Moving != "" {
				t.Fatal("pressure bypassed minimum gain")
			}
			moveNode(s, "b", 2000, "clear")
			s.tick(time.Second)
			st := s.service("web").Status
			if st.MovingFrom == "" || st.Moving == "" {
				t.Fatal("no surge under pressure")
			}
			s.tick(time.Second)
			s.cache = Cache{}
			if state == "missing" {
				v, _ := Load(s.st)
				v.Nodes["a"].Status.Pressure = nil
				s.write(store.Put(v.Nodes["a"].Object()))
			} else {
				moveNode(s, "a", 1000, state)
			}
			s.tick(10 * time.Second)
			want := st.MovingFrom
			if state == "high" {
				want = st.Moving
			}
			if ins := s.instances("Service/web"); len(ins) != 1 || ins[0].Name != want || !spec.RolloutReady(s.service("web")) {
				t.Fatalf("expected %s to survive, got %s", want, nodesOf(ins))
			}
		})
	}
}

func TestResourceMovePressureReservation(t *testing.T) {
	for _, tc := range []struct{ condition, resource string }{{"cpuPressure", "cpu"}, {"memoryPressure", "memory"}, {"diskPressure", "disk"}, {"ioPressure", "iops"}} {
		doc := strings.NewReplacer("cpuPressure", tc.condition, "cpu: 600", tc.resource+": 600", "minGain: 30", "minGain: 30, whenHigh: "+tc.condition).Replace(moveService)
		if _, err := spec.ParseYAML([]byte(doc)); err != nil {
			t.Fatal(err)
		}
		other := "cpu"
		if tc.resource == other {
			other = "memory"
		}
		for _, bad := range []string{strings.Replace(doc, tc.resource+": 600", other+": 600", 1), strings.Replace(doc, ", avoid: ["+tc.condition+"]", "", 1)} {
			if _, err := spec.ParseYAML([]byte(bad)); err == nil || !strings.Contains(err.Error(), "rebalance.whenHigh") {
				t.Errorf("%s: %v", bad, err)
			}
		}
	}
}

func TestResourceMoveWaitsForPlacement(t *testing.T) {
	s := moveSim(t, moveService)
	s.apply(`kind: Service
name: pending
spec:
  run: {exec: pending}
  placement: {nodes: {name: c}}
`)
	s.tick(moveSettle)
	s.tick(time.Second)
	if !unplaced(s.service("pending").Status.Message) || s.service("web").Status.Moving != "" {
		t.Fatal("moved with work pending")
	}
}

func TestResourceMoveRecheck(t *testing.T) {
	for _, change := range []string{"pressure", "gain", "timeout", "loss", "scale"} {
		t.Run(change, func(t *testing.T) {
			s := moveSim(t, moveService)
			s.tick(moveSettle)
			st := s.service("web").Status
			if st.MovingFrom == "" {
				t.Fatal("missing surge")
			}
			switch change {
			case "pressure":
				moveNode(s, "b", 2000, "high")
			case "gain":
				moveNode(s, "b", 1500, "clear")
			case "timeout":
				s.write(store.Status(spec.KindInstance, st.Moving, []byte(`{"phase":"running"}`)))
			case "loss":
				s.stuck["b"] = true
			case "scale":
				s.apply(moveService + "  replicas: 2\n")
			}
			s.tick(time.Second)
			s.tick(moveSettle + 10*time.Second)
			after := s.service("web")
			if !spec.RolloutReady(after) || after.Status.MovingFrom != "" || after.Status.Moving != "" {
				t.Fatalf("stuck surge: %+v", after.Status)
			}
			if change == "scale" {
				if got := nodesOf(s.instances("Service/web")); got != "a,b" {
					t.Fatalf("new generation lost a replica: %s", got)
				}
				return
			}
			ins := s.instances("Service/web")
			if len(ins) != 1 || ins[0].Name != st.MovingFrom {
				t.Fatalf("original not kept: %s", nodesOf(ins))
			}
			if change == "loss" {
				return
			}
			moveNode(s, "b", 2000, "clear")
			s.tick(time.Minute)
			if len(s.instances("Service/web")) != 1 {
				t.Fatal("retried within cooldown")
			}
			s.tick(moveEvery) // GC removes the old copy on this pass.
			if s.st.Get(spec.KindInstance, st.Moving) != nil || s.service("web").Status.Moving != "" {
				t.Fatal("expected collection, not a new surge on a busy pass")
			}
			s.tick(time.Second)
			if s.service("web").Status.MovingFrom == "" {
				t.Fatal("did not retry after cooldown")
			}
		})
	}
}

func TestResourceMoveFilters(t *testing.T) {
	s := moveSim(t, moveService)
	for _, tc := range []struct {
		name  string
		block func(*View)
	}{
		{"allowed", nil},
		{"default", func(v *View) { v.Services["web"].Spec.Rebalance = nil }},
		{"threshold", func(v *View) { v.Services["web"].Spec.Rebalance.MinGain++ }},
		{"unknown source", func(v *View) { v.Nodes["a"].Status.CPU = 0 }},
		{"unknown target", func(v *View) { v.Nodes["b"].Status.CPU = 0 }},
		{"cordon", func(v *View) { v.Nodes["b"].Spec.Unschedulable = true }},
		{"election", func(v *View) { v.Seen["a"] = v.LeaderSince }},
		{"election target", func(v *View) { v.Seen["b"] = v.LeaderSince }},
		{"removed key", func(v *View) { v.WorkerGrants = map[string]WorkerGrant{"b": {}} }},
		{"pressure", func(v *View) { v.Nodes["b"].Status.Pressure["cpuPressure"] = "high" }},
		{"prefer", func(v *View) { v.Services["web"].Spec.Placement.Prefer = spec.Selector{"name": "a"} }},
		{"guard", func(v *View) { v.Services["web"].Status.Guard.UID = 1 }},
		{"canary", func(v *View) {
			v.Routes["app"] = &spec.Route{Spec: spec.RouteSpec{Service: "web", CanaryService: "next"}}
		}},
		{"incomplete", func(v *View) { v.incomplete = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, _ := Load(s.st)
			v.Now = s.now.Add(moveSettle)
			v.LeaderSince = v.Now.Add(-time.Second)
			v.Seen = map[string]time.Time{"a": v.Now, "b": v.Now}
			if tc.block != nil {
				tc.block(v)
			}
			ops := Run(v)
			if tc.block == nil {
				if !v.CheckPlacementIndex || !v.Atomic || len(ops) != 2 || len(v.PlacementNodes) != 2 {
					t.Fatalf("move: %d ops, nodes %v", len(ops), v.PlacementNodes)
				}
			} else if len(ops) != 0 {
				t.Fatalf("unexpected move: %d ops", len(ops))
			}
		})
	}
}

func TestResourceMoveGain(t *testing.T) {
	n := &spec.Node{Status: spec.NodeStatus{CPU: 100, Memory: 100, Disk: 100, IOPS: 100}}
	src := &held{cpu: 90, mem: 80, disk: 70, iops: 60}
	dst := &held{cpu: 10, mem: 30, disk: 40, iops: 20}
	for _, tc := range []struct {
		r    spec.Resources
		want float64
	}{
		{spec.Resources{CPU: 10}, 10},             // source is still 80% reserved
		{spec.Resources{CPU: 40, Memory: 10}, 20}, // memory becomes the bottleneck
		{spec.Resources{Disk: 25}, 5},             // destination is now 65% reserved
		{spec.Resources{IOPS: 20}, 20},
	} {
		if got := moveGain(n, n, src, dst, &tc.r); got < tc.want-1e-8 || got > tc.want+1e-8 {
			t.Errorf("%+v: gain %v want %v", tc.r, got, tc.want)
		}
	}
}

func TestResourceMoveValidation(t *testing.T) {
	const base = `kind: Service
name: web
spec:
  run: {exec: web}
  resources: {cpu: 1}
  placement: {strategy: balanced}
  rebalance: {minGain: 5}
`
	for _, tc := range []struct{ old, change string }{
		{"minGain: 5", "minGain: 0"}, {"minGain: 5", "minGain: 101"},
		{"strategy: balanced", "strategy: binpack"}, {"cpu: 1", "cpu: 0"},
		{"strategy: balanced", "strategy: balanced, failureDomain: zone"},
		{"", "stable: true"}, {"", "every: true"}, {"", "volumes: [{volume: data, path: /data}]"},
		{"", "rollout: {surge: 0, unavailable: 1}"},
	} {
		doc := base + "  " + tc.change + "\n"
		if tc.old != "" {
			doc = strings.Replace(base, tc.old, tc.change, 1)
		}
		if _, err := spec.ParseYAML([]byte(doc)); err == nil || !strings.Contains(err.Error(), "rebalance") {
			t.Errorf("%s: %v", tc.change, err)
		}
	}
}
