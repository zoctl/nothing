package ctrl

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const maintenanceJob = `kind: Job
name: patch
spec:
  every: true
  parallel: 1
  retries: 0
  deadline: 10m
  maintenance: {nodes: [b, a], voters: 3, recovery: 5m, window: 1h}
  run: {exec: patch}
`
const oldBoot = "aa874311-ad8f-43c0-a55c-fe0aa8215097"
const newBoot = "be383703-8bae-45e1-a2d7-c72349150ab2"

// Reload from the serialized store on every tick, like a new leader.
func maintenanceTick(t *testing.T, s *sim, d time.Duration, voters int) *spec.Job {
	t.Helper()
	s.now = s.now.Add(d)
	for n := range s.seen {
		if !s.stuck[n] {
			s.seen[n] = s.now
		}
	}
	s.nodesAct()
	v, errs := Load(s.st)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	v.Now, v.Seen, v.HealthyVoters = s.now, s.seen, voters
	ops := Run(v)
	if len(ops) > 0 {
		s.idx++
		res := s.st.Apply(s.idx, store.Encode(&store.Batch{Ops: ops, Atomic: v.Atomic, Time: s.now}))
		if err, ok := res.(error); ok {
			t.Fatal(err)
		}
		if err := res.(*store.Result).Err(); err != nil {
			t.Fatal(err)
		}
	}
	ins := s.instances("Job/patch")
	if len(ins) > 1 {
		t.Fatal("concurrent assignments", nodesOf(ins))
	}
	if len(ins) > 0 && ins[0].Status.Phase == spec.PhasePending && !v.Atomic {
		t.Fatal("unprotected dispatch")
	}
	return s.job("patch")
}

func TestMaintenanceReboot(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(maintenanceJob)
	s.outputs["patch"] = spec.StringMap{"bootID": oldBoot, "reboot": "true"}
	step := func(node, stage string, d time.Duration) {
		t.Helper()
		j := maintenanceTick(t, s, d, 3)
		p := j.Status.Maintenance
		ins := s.instances(j.Ref())
		if len(ins) != 1 || ins[0].Name != p.Instance || ins[0].Spec.Node != node || ins[0].Spec.Template.Env["NOTHING_MAINTENANCE"] != stage {
			t.Fatalf("want %s %s: %+v %+v", node, stage, j.Status, p)
		}
	}
	step("b", "preflight", time.Second)
	step("b", "update", time.Second)
	step("b", "pre-reboot", time.Second)
	step("b", "reboot", time.Second)
	s.stuck["b"] = true
	for range 2 {
		j := maintenanceTick(t, s, time.Minute, 3)
		if j.Status.Done() || len(s.instances(j.Ref())) != 0 {
			t.Fatalf("advanced with node down: %+v", j.Status)
		}
	}
	s.node("b", nil)
	s.stuck["b"] = false
	step("b", "verify", time.Second)
	s.outputs["patch"] = spec.StringMap{"bootID": newBoot, "reboot": "false"}
	step("b", "postflight", time.Second)
	step("a", "preflight", time.Second)
	step("a", "update", time.Second)
	step("a", "verify", time.Second)
	step("a", "postflight", time.Second)
	j := maintenanceTick(t, s, time.Second, 3)
	if j.Status.Phase != "succeeded" || strings.Join(j.Status.Maintenance.Completed, ",") != "b,a" {
		t.Fatal(j.Status)
	}
}

func TestMaintenanceGuards(t *testing.T) {
	for _, tc := range []string{"dry", "boot unchanged", "no output", "no voter", "lost assignment", "update failed", "overlap", "window", "missing node", "busy", "service"} {
		t.Run(tc, func(t *testing.T) {
			s := newSim(t, "a", "b")
			doc := maintenanceJob
			if tc == "dry" {
				doc = strings.Replace(doc, "nodes:", "dryRun: true, nodes:", 1)
			}
			s.apply(doc)
			s.outputs["patch"] = spec.StringMap{"bootID": oldBoot, "reboot": "true"}
			voters := 3
			switch tc {
			case "no voter":
				voters = 0
			case "missing node":
				s.write(store.Delete(spec.KindNode, "b"))
			case "no output":
				delete(s.outputs, "patch")
			case "window":
				s.now = s.now.Add(50 * time.Minute)
			case "busy":
				s.hold["other"] = true
				s.apply("kind: Job\nname: other\nspec: {run: {exec: busy}}")
			case "service":
				s.apply(fmt.Sprintf(svc, 3, "test"))
			}
			tick := func(d time.Duration) *spec.Job { return maintenanceTick(t, s, d, voters) }
			j := tick(time.Second)
			switch tc {
			case "overlap":
				s.apply(strings.Replace(doc, "name: patch", "name: another", 1))
				tick(time.Second)
				if s.job("another").Status.Phase != "failed" || len(s.instances("Job/another")) != 0 {
					t.Fatal("second run admitted")
				}
				return
			case "lost assignment":
				s.write(store.Delete(spec.KindInstance, j.Status.Maintenance.Instance))
			case "update failed":
				tick(time.Second)
				s.fail["patch"] = true
			case "missing node", "no voter", "busy", "service":
				if j.Status.Attempts != 0 {
					t.Fatal(j.Status)
				}
				j = tick(6 * time.Minute)
			}
			for i := 0; i < 15 && !j.Status.Done(); i++ {
				if tc == "dry" && j.Status.Maintenance.Stage == "reboot" {
					t.Fatal("dry reboot")
				}
				j = tick(5 * time.Second)
			}
			if tc == "dry" {
				if j.Status.Phase != "succeeded" || j.Status.Attempts != 8 {
					t.Fatal(j.Status)
				}
				return
			}
			if j.Status.Phase != "failed" || len(j.Status.Maintenance.Completed) != 0 || len(s.instances(j.Ref())) != 0 {
				t.Fatalf("%+v %+v", j.Status, j.Status.Maintenance)
			}
		})
	}
}

func TestMaintenanceOrder(t *testing.T) {
	s := newSim(t, "a", "b", "c", "d")
	v, _ := Load(s.st)
	v.Leader = "c:1"
	v.Nodes["c"].Status.Address = v.Leader
	m := &spec.Maintenance{Nodes: []string{"b", "a", "c", "d"}}
	p := &spec.MaintenanceStatus{}
	for _, want := range []string{"b", "d", "c", "a"} {
		if got := v.nextTarget(m, p, "a"); got != want {
			t.Fatalf("got %s want %s", got, want)
		}
		p.Completed = append(p.Completed, want)
	}
}

func TestMaintenanceValidation(t *testing.T) {
	for _, pair := range [][2]string{{"parallel: 1", "parallel: 2"}, {"every: true", "every: false"}, {"retries: 0", "retries: 1"}, {"1h", "1m"}, {"b, a", "a, a"}, {"voters: 3", "voters: 2"}, {"exec: patch", "image: example"}, {"exec: patch", "exec: patch, env: {NOTHING_DRY_RUN: false}"}} {
		if _, err := spec.ParseYAML([]byte(strings.Replace(maintenanceJob, pair[0], pair[1], 1))); err == nil {
			t.Errorf("accepted %s", pair[1])
		}
	}
}

func TestLateMaintenanceSchedule(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply("kind: Schedule\nname: weekly\nspec:\n  cron: '30 12 * * 0'\n  job:\n    " + strings.ReplaceAll(strings.TrimSpace(strings.Split(maintenanceJob, "spec:\n")[1]), "\n", "\n  "))
	s.tick(time.Second)
	s.tick(2 * time.Hour)
	s.tick(time.Second)
	jobs, _ := s.st.List(spec.KindJob, nil)
	if len(jobs) != 1 {
		t.Fatal(len(jobs))
	}
	j := s.job(jobs[0].Name)
	if j.Status.Attempts != 0 || j.Status.Message != "maintenance window closed" {
		t.Fatal(j.Status)
	}
}

func TestCancelMaintenance(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(maintenanceJob)
	tick := func() *spec.Job { return maintenanceTick(t, s, time.Second, 3) }
	tick()
	tick()
	s.hold["patch"] = true
	s.apply(maintenanceJob + "  cancel: true\n")
	if j := tick(); j.Status.Done() || len(s.instances(j.Ref())) != 1 {
		t.Fatal(j.Status)
	}
	s.hold["patch"] = false
	if j := tick(); j.Status.Phase != spec.JobCancelled || j.Status.Attempts != 2 {
		t.Fatal(j.Status)
	}
}

func TestMaintenancePrimary(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(fmt.Sprintf(svc, 2, "test"))
	s.tick(time.Second)
	s.tick(time.Second)
	s.apply(strings.Replace(maintenanceJob, "voters:", "primaryService: web, voters:", 1))
	v, _ := Load(s.st)
	v.HealthyVoters = 3
	v.Now, v.Seen = s.now, s.seen
	v.defaults()
	check := func(want, reason string) {
		t.Helper()
		got, why := v.maintenanceHealth(v.Jobs["patch"])
		if got != want || !strings.HasPrefix(why, reason) {
			t.Fatalf("got %q, %q want %q, %q", got, why, want, reason)
		}
	}
	v.LeaderSince = s.now
	check("", "waiting for heartbeat")
	v.LeaderSince = s.now.Add(-time.Second)
	check("", "no primary")
	for _, in := range v.owned("Service/web") {
		in.Status.Roles = []string{"primary"}
		check(in.Spec.Node, "")
		in.Status.Roles = nil
	}
	for _, in := range v.owned("Service/web") {
		in.Status.Roles = []string{"primary"}
	}
	check("", "multiple primaries")
}
