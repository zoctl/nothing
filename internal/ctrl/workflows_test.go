package ctrl

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// startRun starts a run of a workflow as the API does.
func (s *sim) startRun(wf string, inputs map[string]string) (string, error) {
	s.t.Helper()
	st, err := s.start(wf, StartRequest{Inputs: inputs})
	if err != nil {
		return "", err
	}
	return st.Run.Name, nil
}

// start starts a run of a workflow as the API does.
func (s *sim) start(wf string, req StartRequest) (*Started, error) {
	s.t.Helper()
	v, errs := Load(s.st)
	if len(errs) > 0 {
		s.t.Fatal(errs)
	}
	w := v.Workflows[wf]
	if w == nil {
		return nil, fmt.Errorf("no workflow %s", wf)
	}
	req.By = "test"
	st, err := Start(w, v.runsOf()[w.Ref()], req, s.now, func(n string) bool { return v.Runs[n] != nil })
	if err != nil {
		return nil, err
	}
	var ops []store.Op
	switch {
	case st.New:
		ops = append(ops, store.Put(st.Run.Object()).IfVersion(0), store.Put(w.Object()).IfVersion(w.Version))
	case st.Raised:
		ops = append(ops, store.Put(st.Run.Object()).IfVersion(st.Run.Version))
	}
	for _, c := range st.Cancel {
		c.Spec.Cancel = true
		ops = append(ops, store.Put(c.Object()).IfVersion(c.Version))
	}
	if len(ops) > 0 {
		s.write(ops...)
	}
	return st, nil
}

func (s *sim) run(name string) *spec.WorkflowRun {
	o := s.st.Get(spec.KindRun, name)
	if o == nil {
		return nil
	}
	r, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
	if err != nil {
		s.t.Fatal(err)
	}
	return r
}

func (s *sim) workflow(name string) *spec.Workflow {
	w, err := spec.Decode[spec.WorkflowSpec, spec.WorkflowStatus](s.st.Get(spec.KindWorkflow, name))
	if err != nil {
		s.t.Fatal(err)
	}
	return w
}

// changeRun changes a run's spec as the API does.
func (s *sim) changeRun(name string, f func(*spec.WorkflowRunSpec)) {
	r := s.run(name)
	f(&r.Spec)
	s.write(store.Put(r.Object()).IfVersion(r.Version))
}

// ticks runs n ticks, checking the runs after each.
func (s *sim) ticks(n int) {
	s.t.Helper()
	for range n {
		s.tick(time.Second)
		s.checkRuns()
	}
}

// checkRuns holds every run to what it promises: no job starts before
// the jobs it needs have ended, no Job has two tries going at once, and
// a run that's done has every job ended.
func (s *sim) checkRuns() {
	s.t.Helper()
	objs, _ := s.st.List(spec.KindRun, nil)
	for _, o := range objs {
		r, _ := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
		for jn, js := range r.Status.Jobs {
			for _, n := range js.Jobs {
				j := s.job(n)
				if j == nil {
					continue
				}
				for _, need := range r.Spec.Jobs[jn].Needs {
					ns := r.Status.Jobs[need]
					if !ns.Final() || ns.Finished.After(j.Created) {
						s.t.Fatalf("%s: job %s made at %s before %s ended (%s at %s)", r.Name, n, j.Created, need, ns.Phase, ns.Finished)
					}
				}
				if live := s.instances(j.Ref()); len(live) > 1 {
					s.t.Fatalf("%s: %d tries of %s at once", r.Name, len(live), n)
				}
			}
			if r.Status.Done() && !js.Final() {
				s.t.Fatalf("%s %s with job %s %s", r.Name, r.Status.Phase, jn, js.Phase)
			}
		}
	}
}

func phases(r *spec.WorkflowRun) string {
	var out []string
	for _, jn := range sorted(r.Status.Jobs) {
		out = append(out, jn+"="+r.Status.Jobs[jn].Phase)
	}
	return r.Status.Phase + " " + strings.Join(out, ",")
}

const diamond = `
kind: Workflow
name: release
spec:
  jobs:
    a: {run: {exec: a}}
    b: {needs: [a], run: {exec: b}}
    c: {needs: [a], run: {exec: c}}
    d: {needs: [b, c], run: {exec: d}}
    notify: {needs: [d], when: failure, run: {exec: notify}}
    always: {needs: [d], when: always, run: {exec: always}}
`

func TestWorkflowDiamond(t *testing.T) {
	s := newSim(t, "n1", "n2")
	s.apply(diamond)
	name, err := s.startRun("release", nil)
	if err != nil || name != "release-1" {
		t.Fatal(name, err)
	}
	s.ticks(12)
	if got := phases(s.run(name)); got != "succeeded a=succeeded,always=succeeded,b=succeeded,c=succeeded,d=succeeded,notify=skipped" {
		t.Fatal(got)
	}
	if w := s.workflow("release"); w.Status.Last != name || w.Status.LastPhase != spec.RunSucceeded || w.Status.LastSuccess.IsZero() {
		t.Fatalf("%+v", w.Status)
	}
	if j := s.job("release-1-d-0"); j == nil || j.Labels["workflow"] != "release" || j.Labels["run"] != name || j.Owner != "Run/"+name {
		t.Fatalf("%+v", j)
	}

	// b fails: d is skipped, notify runs looking through it, the run fails.
	s.fail["release-2-b-0"] = true
	name, _ = s.startRun("release", nil)
	s.ticks(60) // b's three tries
	r := s.run(name)
	if got := phases(r); got != "failed a=succeeded,always=succeeded,b=failed,c=succeeded,d=skipped,notify=succeeded" {
		t.Fatal(got)
	}
	if !strings.Contains(r.Status.Message, "job b failed") {
		t.Fatal(r.Status.Message)
	}
}

func TestWorkflowFirstFails(t *testing.T) {
	s := newSim(t, "n1")
	s.apply(diamond)
	s.fail["release-1-a-0"] = true
	name, _ := s.startRun("release", nil)
	s.ticks(60)
	if got := phases(s.run(name)); got != "failed a=failed,always=succeeded,b=skipped,c=skipped,d=skipped,notify=succeeded" {
		t.Fatal(got)
	}
}

func TestWorkflowValues(t *testing.T) {
	s := newSim(t, "n1")
	s.apply(`
kind: Workflow
name: ship
spec:
  inputs: {ref: main, env: staging}
  jobs:
    version: {run: {exec: version}}
    build:
      needs: [version]
      env: {REF: "${inputs.ref}", TAG: "${jobs.version.outputs.tag}", PW: "${secret.db.pw}", RUN: "${run.name}"}
      run: {exec: "build ${inputs.env} $${HOME}"}
    prod:
      needs: [build]
      if: inputs.env=prod
      run: {exec: deploy}
`)
	if _, err := s.startRun("ship", map[string]string{"nope": "x"}); err == nil {
		t.Fatal("an input nobody declared")
	}
	s.outputs["ship-1-version-0"] = spec.StringMap{"tag": "v1"}
	name, err := s.startRun("ship", map[string]string{"ref": "v1.2", "env": "${secret.db.pw}"})
	if err != nil {
		t.Fatal(err)
	}
	s.ticks(10)
	r := s.run(name)
	if got := phases(r); got != "succeeded build=succeeded,prod=skipped,version=succeeded" {
		t.Fatal(got)
	}
	if r.Status.Jobs["version"].Outputs["tag"] != "v1" {
		t.Fatalf("%+v", r.Status.Jobs["version"])
	}
	j := s.job("ship-1-build-0")
	want := spec.StringMap{"REF": "v1.2", "TAG": "v1", "PW": "${secret.db.pw}", "RUN": "ship-1"}
	for k, val := range want {
		if j.Spec.Env[k] != val {
			t.Errorf("env %s = %q, want %q", k, j.Spec.Env[k], val)
		}
	}
	// An input's own ${ reaches the run as it was given.
	if j.Spec.Run.Exec != "build $${secret.db.pw} $${HOME}" {
		t.Fatal(j.Spec.Run.Exec)
	}
}

func TestWorkflowConcurrency(t *testing.T) {
	for _, c := range []string{"forbid", "queue", "replace", "allow"} {
		t.Run(c, func(t *testing.T) {
			s := newSim(t, "n1")
			s.apply(fmt.Sprintf("kind: Workflow\nname: w\nspec:\n  concurrency: %s\n  jobs:\n    a: {run: {exec: a}}\n", c))
			s.hold["w-1-a-0"] = true
			first, _ := s.startRun("w", nil)
			s.ticks(3)
			second, err := s.startRun("w", nil)
			if c == "forbid" {
				if !errors.Is(err, ErrBusy) {
					t.Fatal(err)
				}
				return
			}
			s.ticks(3)
			r1, r2 := s.run(first), s.run(second)
			switch c {
			case "queue":
				if r1.Status.Phase != spec.RunRunning || r2.Status.Phase != spec.RunPending {
					t.Fatal(phases(r1), phases(r2))
				}
				delete(s.hold, "w-1-a-0")
				s.ticks(6)
				if r2 = s.run(second); r2.Status.Phase != spec.RunSucceeded {
					t.Fatal(phases(r2))
				}
			case "replace":
				if r1.Status.Phase != spec.RunCancelled || r2.Status.Phase == spec.RunPending {
					t.Fatal(phases(r1), phases(r2))
				}
				s.ticks(2)
				if j := s.job("w-1-a-0"); j.Status.Phase != spec.JobCancelled || len(s.instances(j.Ref())) > 0 {
					t.Fatalf("%+v", j.Status)
				}
			case "allow":
				if r1.Status.Phase != spec.RunRunning || r2.Status.Phase != spec.RunSucceeded {
					t.Fatal(phases(r1), phases(r2))
				}
			}
		})
	}
}

// A queue runs parallel runs at once, the highest priority first, then
// the oldest; a key comes to the run it names while that's still going.
func TestWorkflowQueue(t *testing.T) {
	s := newSim(t, "n1")
	s.apply("kind: Workflow\nname: q\nspec:\n  concurrency: queue\n  parallel: 2\n  inputs: {item: x}\n  jobs:\n    a: {run: {exec: 'do ${inputs.item}'}}\n")
	prio := []int{0, 0, 5, 1, 5, 0}
	var names []string
	for i, p := range prio {
		st, err := s.start("q", StartRequest{Inputs: map[string]string{"item": fmt.Sprint(i)}, Key: fmt.Sprint("item-", i), Priority: p})
		if err != nil || !st.New {
			t.Fatal(st, err)
		}
		names = append(names, st.Run.Name)
		s.hold[st.Run.Name+"-a-0"] = true
	}
	// The same key again: the same run, and a higher priority raises it.
	st, err := s.start("q", StartRequest{Key: "item-5", Priority: 3})
	if err != nil || st.New || st.Run.Name != names[5] || !st.Raised {
		t.Fatal(st, err)
	}
	if st, _ = s.start("q", StartRequest{Key: "item-5", Priority: 1}); st.New || st.Raised {
		t.Fatal(st)
	}

	// Let one run end at a time: the next in the queue takes its place.
	var order []string
	going := map[string]bool{}
	for step := range len(names) {
		s.ticks(6)
		running := 0
		for _, n := range names {
			if r := s.run(n); r.Status.Phase == spec.RunRunning {
				running++
				if !going[n] {
					going[n] = true
					order = append(order, n)
				}
			}
		}
		if want := min(2, len(names)-step); running != want {
			t.Fatalf("step %d: %d runs at once, want %d (%v)", step, running, want, order)
		}
		if w := s.workflow("q"); w.Status.Running != running || w.Status.Pending != len(names)-len(order) {
			t.Fatalf("%+v, %d running, %d started", w.Status, running, len(order))
		}
		for _, n := range order {
			if s.hold[n+"-a-0"] {
				delete(s.hold, n+"-a-0")
				break
			}
		}
	}
	// The first two by priority start together, then one as each ends.
	want := []string{"q-3", "q-5", "q-6", "q-4", "q-1", "q-2"}
	if !slices.Equal(order[2:], want[2:]) || !slices.Contains(order[:2], "q-3") || !slices.Contains(order[:2], "q-5") {
		t.Fatal(order)
	}
	if j := s.job("q-6-a-0"); j.Spec.Priority != 3 || j.Spec.Run.Exec != "do 5" {
		t.Fatalf("%+v", j.Spec)
	}
	// A key whose run ended makes a new one.
	for _, n := range names {
		delete(s.hold, n+"-a-0")
	}
	s.ticks(5)
	if st, _ = s.start("q", StartRequest{Key: "item-5"}); !st.New {
		t.Fatal(st)
	}
}

// dedup pending comes to a run with the key only while it waits.
func TestWorkflowDedupPending(t *testing.T) {
	s := newSim(t, "n1")
	s.apply("kind: Workflow\nname: q\nspec:\n  concurrency: queue\n  dedup: pending\n  jobs:\n    a: {run: {exec: a}}\n")
	s.hold["q-1-a-0"] = true
	first, _ := s.start("q", StartRequest{Key: "k"})
	s.ticks(2)
	second, _ := s.start("q", StartRequest{Key: "k"}) // the first is running
	third, _ := s.start("q", StartRequest{Key: "k"})  // the second waits
	if !second.New || third.New || third.Run.Name != second.Run.Name || first.Run.Name == second.Run.Name {
		t.Fatal(first.Run.Name, second.Run.Name, third.Run.Name)
	}
	if _, err := s.start("q", StartRequest{Key: "a\nb"}); err == nil {
		t.Fatal("a key with a newline")
	}
}

// keepFor removes finished runs that long after they ended.
func TestWorkflowKeepFor(t *testing.T) {
	s := newSim(t, "n1")
	s.apply("kind: Workflow\nname: w\nspec:\n  concurrency: allow\n  keepFor: 1m\n  jobs:\n    a: {run: {exec: a}}\n")
	old, _ := s.startRun("w", nil)
	s.ticks(40)
	late, _ := s.startRun("w", nil)
	s.ticks(25)
	if s.run(old) != nil || s.job(old+"-a-0") != nil || s.run(late) == nil {
		t.Fatal("keepFor")
	}
	s.ticks(40)
	if s.run(late) != nil {
		t.Fatal(late, "kept")
	}
}

// Pending jobs are placed the highest priority first.
func TestJobPriority(t *testing.T) {
	s := newSim(t)
	n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1"},
		Status: spec.NodeStatus{Ready: true, OS: "linux", Arch: "arm64", Runtimes: []string{spec.RuntimeExec}, CPU: 1000}}
	s.write(store.Put(n.Object()))
	s.seen["n1"] = s.now
	s.apply("kind: Job\nname: a-low\nspec: {run: {exec: x}, resources: {cpu: 800}}\n---\nkind: Job\nname: b-high\nspec: {priority: 10, run: {exec: x}, resources: {cpu: 800}}\n")
	s.hold["a-low"], s.hold["b-high"] = true, true
	s.ticks(2)
	if len(s.instances("Job/b-high")) != 1 || len(s.instances("Job/a-low")) != 0 {
		t.Fatal("a-low placed before b-high")
	}
}

func TestWorkflowCancelAndDeadline(t *testing.T) {
	s := newSim(t, "n1")
	s.apply(diamond)
	s.hold["release-1-a-0"] = true
	name, _ := s.startRun("release", nil)
	s.ticks(3)
	s.changeRun(name, func(r *spec.WorkflowRunSpec) { r.Cancel = true })
	s.ticks(3)
	r := s.run(name)
	if got := phases(r); got != "cancelled a=cancelled,always=cancelled,b=cancelled,c=cancelled,d=cancelled,notify=cancelled" {
		t.Fatal(got)
	}
	j := s.job("release-1-a-0")
	if !j.Spec.Cancel || j.Status.Phase != spec.JobCancelled || len(s.instances(j.Ref())) > 0 {
		t.Fatalf("%+v %+v", j.Spec, j.Status)
	}

	s.apply(strings.Replace(diamond, "spec:\n", "spec:\n  deadline: 1m\n", 1))
	s.hold["release-2-a-0"] = true
	name, _ = s.startRun("release", nil)
	s.ticks(30)
	if r := s.run(name); r.Status.Phase != spec.RunRunning {
		t.Fatal(phases(r))
	}
	s.ticks(40)
	if r := s.run(name); r.Status.Phase != spec.RunCancelled || !strings.Contains(r.Status.Message, "deadline") {
		t.Fatal(phases(r), r.Status.Message)
	}
}

func TestJobCancel(t *testing.T) {
	s := newSim(t, "n1")
	s.apply("kind: Job\nname: j\nspec: {run: {exec: x}}\n")
	s.hold["j"] = true
	s.ticks(3)
	j := s.job("j")
	j.Spec.Cancel = true
	s.write(store.Put(j.Object()).IfVersion(j.Version))
	s.ticks(3)
	if j = s.job("j"); j.Status.Phase != spec.JobCancelled || len(s.instances("Job/j")) > 0 {
		t.Fatalf("%+v", j.Status)
	}
}

func TestWorkflowKeepAndDelete(t *testing.T) {
	s := newSim(t, "n1")
	s.apply("kind: Workflow\nname: w\nspec:\n  keep: 2\n  jobs:\n    a: {run: {exec: a}}\n")
	for range 4 {
		if _, err := s.startRun("w", nil); err != nil {
			t.Fatal(err)
		}
		s.ticks(4)
	}
	runs, _ := s.st.List(spec.KindRun, nil)
	jobs, _ := s.st.List(spec.KindJob, nil)
	if len(runs) != 2 || runs[0].Name != "w-3" || runs[1].Name != "w-4" || len(jobs) != 2 {
		t.Fatalf("%d runs (%v), %d jobs", len(runs), runs, len(jobs))
	}
	s.write(store.Delete(spec.KindWorkflow, "w"))
	s.ticks(3)
	runs, _ = s.st.List(spec.KindRun, nil)
	jobs, _ = s.st.List(spec.KindJob, nil)
	if len(runs)+len(jobs) > 0 {
		t.Fatalf("%d runs, %d jobs left", len(runs), len(jobs))
	}
}

func TestWorkflowMatrixAndWait(t *testing.T) {
	s := newSim(t, "n1")
	s.apply(`
kind: Workflow
name: m
spec:
  jobs:
    build:
      matrix: {arch: [arm64, amd64, riscv], n: [1]}
      parallel: 2
      run: {exec: "build ${matrix.arch} ${matrix.n}"}
    approve: {needs: [build], wait: approval}
    soak: {needs: [approve], wait: 1m}
    deploy: {needs: [soak], run: {exec: deploy}}
`)
	for i := range 3 {
		s.hold[fmt.Sprintf("m-1-build-%d", i)] = true
	}
	name, _ := s.startRun("m", nil)
	s.ticks(3)
	if r := s.run(name); len(r.Status.Jobs["build"].Jobs) != 2 {
		t.Fatalf("%+v", r.Status.Jobs["build"])
	}
	if j := s.job("m-1-build-1"); j.Spec.Run.Exec != "build amd64 1" {
		t.Fatal(j.Spec.Run.Exec)
	}
	for i := range 3 {
		delete(s.hold, fmt.Sprintf("m-1-build-%d", i))
	}
	s.ticks(8)
	r := s.run(name)
	if got := phases(r); got != "running approve=waiting,build=succeeded,deploy=pending,soak=pending" {
		t.Fatal(got)
	}
	s.changeRun(name, func(r *spec.WorkflowRunSpec) { r.Approved = append(r.Approved, "approve") })
	s.ticks(30)
	if r := s.run(name); r.Status.Jobs["soak"].Phase != spec.JobWaiting {
		t.Fatal(phases(r))
	}
	s.ticks(40)
	if r := s.run(name); r.Status.Phase != spec.RunSucceeded {
		t.Fatal(phases(r))
	}
}

func TestScheduleStartsWorkflow(t *testing.T) {
	s := newSim(t, "n1")
	s.apply(`
kind: Workflow
name: w
spec:
  workspace: true
  inputs: {env: dev}
  jobs:
    a: {run: {exec: "a ${inputs.env}"}}
---
kind: Schedule
name: nightly
spec:
  cron: "* * * * *"
  workflow: w
  inputs: {env: prod}
`)
	s.ticks(70)
	r := s.run("w-1")
	if r == nil || r.Spec.Inputs["env"] != "prod" || r.Labels["schedule"] != "nightly" || r.Status.Phase != spec.RunSucceeded {
		t.Fatalf("%+v", r)
	}
	if j := s.job("w-1-a-0"); j.Spec.Run.Exec != "a prod" || j.Spec.WorkspaceUID != r.UID {
		t.Fatalf("scheduled job command %q, workspace UID %d, want %d", j.Spec.Run.Exec, j.Spec.WorkspaceUID, r.UID)
	}
	sc, _ := spec.Decode[spec.ScheduleSpec, spec.ScheduleStatus](s.st.Get(spec.KindSchedule, "nightly"))
	if sc.Status.LastJob != "w-1" {
		t.Fatalf("%+v", sc.Status)
	}
}

func TestWorkflowDedicatedWorkerRerun(t *testing.T) {
	s := newSim(t)
	s.apply(`kind: Workflow
name: build
spec: {workspace: true, jobs: {a: {run: {exec: a}}}}`)
	for _, dedicated := range []bool{false, true} {
		w := s.workflow("build")
		w.Spec.DedicatedWorker = dedicated
		old, err := NewRun(w, nil, "test", s.now, nil)
		if err != nil {
			t.Fatal(err)
		}
		if dedicated {
			old.Spec.Worker = "previous"
		}
		w.Spec.DedicatedWorker = !dedicated
		r, err := Rerun(w, old, false, "test", s.now, nil)
		if err != nil {
			t.Fatal(err)
		}
		if r.Spec.Worker != "" {
			t.Fatal("rerun inherited worker")
		}
		if r.Spec.DedicatedWorker != dedicated {
			t.Fatalf("rerun dedicatedWorker = %t, want %t", r.Spec.DedicatedWorker, dedicated)
		}
	}
}

func TestWorkflowDedicatedWorker(t *testing.T) {
	s := newSim(t, "shared")
	s.apply(`
kind: Workflow
name: build
spec:
  workspace: true
  dedicatedWorker: true
  jobs:
    a: {run: {exec: a}}
    b: {needs: [a], run: {exec: b}}
---
kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 2
  aws: {region: us-east-1, group: workers, secret: aws}
`)
	name, err := s.startRun("build", nil)
	if err != nil {
		t.Fatal(err)
	}
	s.ticks(5)
	r := s.run(name)
	if !r.Spec.DedicatedWorker || r.Spec.Jobs["a"].DedicatedWorker {
		t.Fatal("dedicatedWorker belongs on the run, not its job definitions")
	}
	j := s.job(spec.RunJobName(name, "a", 0))
	if j == nil || !j.Spec.DedicatedWorker || j.Status.Attempts != 0 || !unplaced(j.Status.Message) {
		t.Fatalf("expected a job waiting for a dedicated worker: %+v", j)
	}
	if p := s.pool("cloud"); p.Status.Desired != 0 {
		t.Fatalf("dedicated job grew the pool: %+v", p.Status)
	}

	s.node("builder", nil)
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, "builder"))
	n.Status.WorkspaceRun = fmt.Sprintf("%s/%d", name, r.UID)
	s.write(store.Put(n.Object()))
	s.ticks(3)
	r = s.run(name)
	if s.job(j.Name).Status.Attempts != 0 || r.Status.Node != "" {
		t.Fatal("placed before claim")
	}
	r.Spec.Worker = "builder"
	s.write(store.Put(r.Object()))
	s.ticks(12)
	r = s.run(name)
	if r.Status.Phase != spec.RunSucceeded || r.Status.Node != "builder" {
		t.Fatal(phases(r), r.Status.Node)
	}
	for _, jn := range []string{"a", "b"} {
		j := s.job(spec.RunJobName(name, jn, 0))
		if !j.Spec.DedicatedWorker || j.Spec.WorkspaceKey() != n.Status.WorkspaceRun || r.Status.Jobs[jn].Node != n.Name {
			t.Fatalf("%s did not run on its dedicated worker", jn)
		}
	}
}

func TestWorkspaceWorker(t *testing.T) {
	s := newSim(t, "builder")
	s.apply(`
kind: Workflow
name: build
spec:
  workspace: true
  jobs:
    a: {run: {exec: a}}
    b: {needs: [a], run: {exec: b}}
---
kind: Service
name: all
spec: {every: true, run: {exec: service}}
---
kind: Job
name: other
spec: {run: {exec: other}}
`)
	name, err := s.startRun("build", nil)
	if err != nil {
		t.Fatal(err)
	}
	uid := s.run(name).UID
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, "builder"))
	n.Status.WorkspaceRun = fmt.Sprintf("%s/%d", name, uid+1)
	s.write(store.Put(n.Object()))
	s.ticks(4)
	if ins, _ := s.st.List(spec.KindInstance, nil); len(ins) != 0 {
		t.Fatal("assigned to wrong Run UID")
	}
	n.Status.WorkspaceRun = fmt.Sprintf("%s/%d", name, uid)
	s.write(store.Put(n.Object()))
	v, _ := Load(s.st)
	v.Now, v.LeaderSince, v.Seen = s.now, s.now, s.seen
	tmpl := &v.Jobs[spec.RunJobName(name, "a", 0)].Spec.Template
	if v.fits(n, tmpl) == "" {
		t.Fatal("placed without a key")
	}
	v.WorkerGrants = map[string]WorkerGrant{"builder": {Expires: s.now.Add(time.Minute), Confirmed: true}}
	if v.fits(n, tmpl) != waitingForPlacement {
		t.Fatal("trusted election seed")
	}
	v.LeaderSince = s.now.Add(-time.Second)
	if why := v.fits(n, tmpl); why != "" {
		t.Fatal(why)
	}
	s.ticks(12)
	ins, _ := s.st.List(spec.KindInstance, nil)
	if r := s.run(name); r.Status.Phase != spec.RunSucceeded || r.Status.Node != "builder" || len(ins) != 2 {
		t.Fatal("dedicated worker failed to run exactly the workspace jobs")
	}
	for _, o := range ins {
		in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if in.Spec.Template.WorkspaceKey() != n.Status.WorkspaceRun {
			t.Fatal("unstamped instance")
		}
	}
	s.apply(`
kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 2
  aws: {region: us-east-1, group: workers, secret: aws}
`)
	n.Labels = map[string]string{"pool": "cloud"}
	s.write(store.Put(n.Object()))
	s.ticks(2)
	if p := s.pool("cloud"); p.Status.Nodes != 0 || len(p.Status.Idle) != 0 {
		t.Fatal("dedicated worker counted as Pool capacity")
	}
	if _, err := spec.ParseYAML([]byte(`{kind: Job, name: fake, spec: {workspaceUID: 4, run: {exec: other}}}`)); err == nil {
		t.Fatal("accepted a user-supplied workspace UID")
	}
}

func TestWorkflowWorkspace(t *testing.T) {
	s := newSim(t, "n1", "n2", "n3")
	s.apply(`
kind: Workflow
name: ws
spec:
  workspace: true
  jobs:
    a: {run: {exec: a}}
    b: {run: {exec: b}}
    c: {needs: [a, b], run: {exec: c}}
`)
	name, _ := s.startRun("ws", nil)
	s.ticks(10)
	r := s.run(name)
	if r.Status.Phase != spec.RunSucceeded || r.Status.Node == "" {
		t.Fatal(phases(r), r.Status.Node)
	}
	for _, jn := range []string{"a", "b", "c"} {
		j := s.job(spec.RunJobName(name, jn, 0))
		if j.Spec.Workspace != name || r.Status.Jobs[jn].Node != r.Status.Node {
			t.Fatalf("%s: workspace %q on %s, run on %s", jn, j.Spec.Workspace, r.Status.Jobs[jn].Node, r.Status.Node)
		}
	}

	// The node goes: the run fails.
	s.hold["ws-2-a-0"] = true
	name, _ = s.startRun("ws", nil)
	s.ticks(3)
	node := s.run(name).Status.Node
	if node == "" {
		t.Fatal("no node")
	}
	s.stuck[node] = true
	s.ticks(40)
	if r := s.run(name); r.Status.Phase != spec.RunFailed || !strings.Contains(r.Status.Message, node) {
		t.Fatal(phases(r), r.Status.Message)
	}
}

// A cluster restored from a v0.1.0 snapshot takes a workflow and runs it
// beside what it had.
func TestWorkflowOnV010Snapshot(t *testing.T) {
	data, err := os.ReadFile("../store/testdata/v0.1.0.json")
	if err != nil {
		t.Fatal(err)
	}
	s := newSim(t)
	if err := s.st.Restore(data); err != nil {
		t.Fatal(err)
	}
	s.idx = s.st.Index()
	s.node("n1", nil) // a v0.1.0 node, as its agent reports it now
	s.apply(diamond)
	name, err := s.startRun("release", nil)
	if err != nil {
		t.Fatal(err)
	}
	s.ticks(12)
	if r := s.run(name); r.Status.Phase != spec.RunSucceeded {
		t.Fatal(phases(r))
	}
	if j := s.job("once"); j.Status.Phase != spec.JobSucceeded {
		t.Fatalf("%+v", j.Status)
	}
}

// TestRandomWorkflows runs random DAGs with random failures: every run
// ends, no job starts before its needs end, and each job's phase follows
// from its needs'.
func TestRandomWorkflows(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	s := newSim(t, "n1", "n2", "n3")
	for round := range 30 {
		n := 1 + rng.Intn(8)
		var b strings.Builder
		fmt.Fprintf(&b, "kind: Workflow\nname: r%d\nspec:\n  jobs:\n", round)
		names := make([]string, n)
		for i := range n {
			names[i] = fmt.Sprintf("j%d", i)
			var needs []string
			for k := range i {
				if rng.Intn(3) == 0 {
					needs = append(needs, names[k])
				}
			}
			when := []string{"success", "failure", "always"}[rng.Intn(3)]
			fmt.Fprintf(&b, "    %s: {needs: [%s], when: %s, retries: %d, backoff: 1s, run: {exec: x}}\n", names[i], strings.Join(needs, ", "), when, rng.Intn(2))
			if rng.Intn(4) == 0 {
				s.fail[fmt.Sprintf("r%d-1-%s-0", round, names[i])] = true
			}
		}
		s.apply(b.String())
		name, err := s.startRun(fmt.Sprintf("r%d", round), nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; s.run(name).Status.Phase != spec.RunSucceeded && s.run(name).Status.Phase != spec.RunFailed; i++ {
			if i > 200 {
				t.Fatalf("%s never ends: %s\n%s", name, phases(s.run(name)), b.String())
			}
			s.ticks(1)
		}
		r := s.run(name)
		bad := false
		for _, jn := range names {
			js, wj := r.Status.Jobs[jn], r.Spec.Jobs[jn]
			failed := s.fail[spec.RunJobName(name, jn, 0)]
			want := spec.JobSucceeded
			if failed {
				want = spec.JobFailed
			}
			if whenFails(&wj, r.Spec.Jobs, &r.Status) != "" {
				want = spec.JobSkipped
			}
			if js.Phase != want {
				t.Fatalf("%s: job %s %s, want %s\n%s", name, jn, js.Phase, want, b.String())
			}
			bad = bad || js.Phase == spec.JobFailed
		}
		if bad != (r.Status.Phase == spec.RunFailed) {
			t.Fatalf("%s: %s", name, phases(r))
		}
	}
}
