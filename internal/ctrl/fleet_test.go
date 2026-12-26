package ctrl

import (
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const fleetDoc = `kind: Job
name: patch
spec:
  every: true
  parallel: 1
  retries: 0
  deadline: 1m
  maintenance: {nodes: [b, a], voters: 3, recovery: 1m, window: 1h, supervisorVersion: v2}
`

func TestFleetResume(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(fleetDoc)
	beat := func(name, version string) {
		v, _ := Load(s.st)
		n := v.Nodes[name]
		n.Status.FleetOnly = true
		n.Status.Version = "v2"
		n.Status.InstalledVersion = "v2"
		n.Status.SupervisorVersion = version
		s.write(store.Put(n.Object()))
	}
	beat("a", "v1")
	beat("b", "v1")
	tick := func(d time.Duration, voters int, target, stage string) *spec.Job {
		t.Helper()
		j := maintenanceTick(t, s, d, voters)
		p := j.Status.Maintenance
		if p == nil || p.Target != target || p.Stage != stage || len(s.instances(j.Ref())) != 0 {
			t.Fatalf("want %s %s: %+v %+v", target, stage, j.Status, p)
		}
		return j
	}
	tick(time.Second, 2, "", "")
	tick(time.Second, 3, "b", "restart")
	view := func() *View {
		v, _ := Load(s.st)
		v.Now, v.Seen, v.HealthyVoters, v.TTL = s.now, s.seen, 3, 30*time.Second
		return v
	}
	v := view()
	if !v.FleetExit("b", "v2") || v.FleetExit("a", "v2") || v.FleetExit("b", "v1") || v.SupervisorIdle("b") {
		t.Fatal("wrong exit gate")
	}
	for _, change := range []func(*View){
		func(v *View) { v.LeaderSince = s.now },
		func(v *View) { v.HealthyVoters = 2 },
		func(v *View) { v.Nodes["a"].Status.FleetOnly = false },
		func(v *View) { v.Nodes["b"].Spec.Drain = true },
		func(v *View) { v.Jobs["patch"].Spec.Cancel = true },
		func(v *View) { v.Now = v.Now.Add(v.TTL) },
		func(v *View) { v.Jobs["patch"].Status.Maintenance.Until = s.now.Add(time.Minute) },
		func(v *View) { v.Nodes["b"].Status.InstalledVersion = "v3" },
		func(v *View) { v.BeatVersions = map[string]uint64{} },
		func(v *View) {
			v.Instances["x"] = &spec.Instance{Spec: spec.InstanceSpec{Node: "b"}, Status: spec.InstanceStatus{Phase: spec.PhaseLost}}
		},
	} {
		v := view()
		change(v)
		if v.FleetExit("b", "v2") {
			t.Fatal("unsafe exit")
		}
	}
	cancelled := view()
	j := cancelled.Jobs["patch"]
	j.Status.Phase = spec.JobCancelled
	if !cancelled.maintenanceReservations()["b"] || cancelled.FleetExit("b", "v2") {
		t.Fatal("cancel must stop new exits but keep reservation")
	}
	beat("b", "v2")
	tick(time.Second, 3, "b", "settle")
	// A new leader can't count time without observations toward recovery.
	elected := view()
	elected.LeaderSince = elected.Now.Add(time.Second)
	elected.Now = elected.Now.Add(2 * time.Minute)
	elected.Seen = map[string]time.Time{"a": elected.Now, "b": elected.Now}
	Run(elected)
	if p := elected.Jobs["patch"].Status.Maintenance; p.Target != "b" || !p.Since.Equal(elected.Now) {
		t.Fatal(p)
	}
	tick(time.Minute, 2, "b", "restart")
	tick(time.Second, 3, "b", "settle")
	tick(59*time.Second, 3, "b", "settle")
	tick(time.Second, 3, "", "")
	tick(time.Second, 3, "a", "restart")
	beat("b", "v1")
	if view().FleetExit("a", "v2") {
		t.Fatal("canary regressed")
	}
	beat("b", "v2")
	beat("a", "v2")
	tick(time.Second, 3, "a", "settle")
	j = tick(time.Minute, 3, "", "")
	if j.Status.Phase != spec.JobSucceeded || strings.Join(j.Status.Maintenance.Completed, ",") != "b,a" {
		t.Fatal(j.Status)
	}
}

func TestFleetWindow(t *testing.T) {
	s := newSim(t, "a")
	s.apply(fleetDoc)
	if j := maintenanceTick(t, s, time.Second, 3); j.Status.Message != "missing node b" {
		t.Fatal(j.Status)
	}
	if j := maintenanceTick(t, s, time.Hour, 3); j.Status.Phase != spec.JobFailed {
		t.Fatal(j.Status)
	}
}

func TestFleetInvalid(t *testing.T) {
	for _, doc := range []string{fleetDoc + "  run: {exec: update}\n", strings.Replace(fleetDoc, "v2", "v2, dryRun: true", 1), strings.Replace(fleetDoc, "v2", "supervisor-only", 1), strings.Replace(fleetDoc, "v2", "bad name", 1)} {
		if _, err := spec.ParseYAML([]byte(doc)); err == nil {
			t.Fatal(doc)
		}
	}
}
