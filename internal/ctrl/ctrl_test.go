package ctrl

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Reading an Instance from a later batch than its Job can make GC stop
// a brand new assignment as an orphan.
func TestViewBatchConsistency(t *testing.T) {
	st := store.New()
	job := &spec.Job{Meta: spec.Meta{Kind: spec.KindJob, Name: "build"}}
	in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "build-1", Owner: job.Ref()}}
	batch := store.Encode(&store.Batch{Atomic: true, Ops: []store.Op{store.Put(job.Object()), store.Put(in.Object())}})
	st.Apply(1, batch)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := uint64(2); i <= 200; i++ {
			st.Apply(i, batch)
		}
	}()
	defer func() { <-done }()
	var cache Cache
	for {
		v, errs := cache.Load(st)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		j, i := v.Jobs[job.Name].Version, v.Instances[in.Name].Version
		if j != i {
			t.Fatalf("Job at index %d, Instance at %d", j, i)
		}
		select {
		case <-done:
			return
		default:
		}
	}
}

// sim is a cluster on a store: ticks run the controllers and apply their
// writes, and fake nodes start what's asked of them.
type sim struct {
	t     testing.TB
	st    *store.Store
	idx   uint64
	now   time.Time
	seen  map[string]time.Time
	fail  map[string]bool // instance owner names whose instances fail
	stuck map[string]bool // nodes that stop answering
	// hold keeps instances of these owner names running, and outputs
	// is what a job's instances write to $NOTHING_OUTPUT.
	hold    map[string]bool
	outputs map[string]spec.StringMap
	ids     int
	cache   Cache
}

func newSim(t testing.TB, nodes ...string) *sim {
	s := &sim{t: t, st: store.New(), now: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC), seen: map[string]time.Time{}, fail: map[string]bool{}, stuck: map[string]bool{},
		hold: map[string]bool{}, outputs: map[string]spec.StringMap{}}
	for _, n := range nodes {
		s.node(n, nil)
	}
	return s
}

func (s *sim) write(ops ...store.Op) {
	s.t.Helper()
	s.idx++
	r := s.st.Apply(s.idx, store.Encode(&store.Batch{Ops: ops, Time: s.now}))
	if err, ok := r.(error); ok {
		s.t.Fatal(err)
	}
	if err := r.(*store.Result).Err(); err != nil {
		s.t.Fatalf("write: %v", err)
	}
}

func (s *sim) node(name string, labels map[string]string, runtimes ...string) {
	if len(runtimes) == 0 {
		runtimes = []string{spec.RuntimeExec}
	}
	n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: name, Labels: labels},
		Status: spec.NodeStatus{Ready: true, OS: "linux", Arch: "arm64", Runtimes: runtimes, Volumes: map[string]string{"data": "/srv"}}}
	s.write(store.Put(n.Object()))
	s.seen[name] = s.now
}

func (s *sim) apply(doc string) {
	s.t.Helper()
	objs, err := spec.ParseYAML([]byte(doc))
	if err != nil {
		s.t.Fatal(err)
	}
	for _, o := range objs {
		s.write(store.Put(o))
	}
}

// tick moves time on, lets the nodes act on their instances, then runs
// the controllers once.
func (s *sim) tick(d time.Duration) {
	s.t.Helper()
	s.now = s.now.Add(d)
	for name := range s.seen {
		if !s.stuck[name] {
			s.seen[name] = s.now
		}
	}
	s.nodesAct()
	v, errs := s.cache.Load(s.st)
	if len(errs) > 0 {
		s.t.Fatal(errs)
	}
	v.Now, v.Seen = s.now, s.seen
	v.NewID = func() string { s.ids++; return fmt.Sprintf("%05d", s.ids) }
	ops := Run(v)
	s.cacheIsTrue()
	if len(ops) > 0 {
		s.write(ops...)
	}
}

// cacheIsTrue checks what the cache keeps for the next pass against the
// store: a controller that changed an object and didn't write it would
// leave its change there.
func (s *sim) cacheIsTrue() {
	s.t.Helper()
	if _, bench := s.t.(*testing.B); bench {
		return
	}
	for ref, e := range s.cache.m {
		var fresh any
		var err error
		switch e.from.Kind {
		case spec.KindRoute:
			fresh, err = spec.Decode[spec.RouteSpec, spec.RouteStatus](e.from)
		case spec.KindService:
			fresh, err = spec.Decode[spec.ServiceSpec, spec.ServiceStatus](e.from)
		case spec.KindJob:
			fresh, err = spec.Decode[spec.JobSpec, spec.JobStatus](e.from)
		case spec.KindSchedule:
			fresh, err = spec.Decode[spec.ScheduleSpec, spec.ScheduleStatus](e.from)
		case spec.KindNode:
			fresh, err = spec.Decode[spec.NodeSpec, spec.NodeStatus](e.from)
		case spec.KindInstance:
			fresh, err = spec.Decode[spec.InstanceSpec, spec.InstanceStatus](e.from)
		case spec.KindPool:
			fresh, err = spec.Decode[spec.PoolSpec, spec.PoolStatus](e.from)
		case spec.KindWorkflow:
			fresh, err = spec.Decode[spec.WorkflowSpec, spec.WorkflowStatus](e.from)
		case spec.KindRun:
			fresh, err = spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](e.from)
		}
		if err != nil {
			s.t.Fatal(err)
		}
		if !reflect.DeepEqual(fresh, e.typed) {
			a, _ := json.Marshal(fresh)
			b, _ := json.Marshal(e.typed)
			s.t.Fatalf("%s/%s was changed in the view and not written:\n stored %s\n cached %s", ref.kind, ref.name, a, b)
		}
	}
}

// nodesAct plays each answering node: pending starts and is ready, a
// stop request stops, failing owners exit 1, jobs exit 0.
func (s *sim) nodesAct() {
	objs, _ := s.st.List(spec.KindInstance, nil)
	for _, o := range objs {
		in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if s.stuck[in.Spec.Node] {
			continue
		}
		st := in.Status
		owner := strings.SplitN(in.Owner, "/", 2)[1]
		switch {
		case in.Spec.Desired == spec.DesiredStop && !st.Terminal():
			st.Phase, st.Ready, st.Finished = spec.PhaseStopped, false, s.now
		case in.Spec.Desired == spec.DesiredRun && in.Spec.Restart == spec.RestartNever && st.Phase == spec.PhaseRunning && !s.hold[owner]:
			st.Phase, st.Ready, st.Finished, st.Outputs = spec.PhaseSucceeded, false, s.now, s.outputs[owner]
		case in.Spec.Desired == spec.DesiredRun && (st.Phase == spec.PhasePending || st.Phase == spec.PhaseLost):
			if s.fail[owner] {
				st.Phase, st.Finished, st.ExitCode, st.Message = spec.PhaseFailed, s.now, 1, "exit 1"
			} else if in.Spec.Restart == spec.RestartNever && !s.hold[owner] {
				st.Phase, st.Finished, st.Outputs = spec.PhaseSucceeded, s.now, s.outputs[owner]
			} else {
				st.Phase, st.Ready, st.ReadySince, st.Started = spec.PhaseRunning, true, s.now, s.now
			}
		default:
			continue
		}
		b, _ := json.Marshal(st)
		s.write(store.Status(spec.KindInstance, in.Name, b))
	}
}

func (s *sim) instances(owner string) (live []*spec.Instance) {
	objs, _ := s.st.List(spec.KindInstance, nil)
	for _, o := range objs {
		in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if in.Owner == owner && in.Spec.Desired == spec.DesiredRun && !in.Status.Terminal() {
			live = append(live, in)
		}
	}
	return
}

func (s *sim) service(name string) *spec.Service {
	o := s.st.Get(spec.KindService, name)
	if o == nil {
		return nil
	}
	sv, _ := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
	return sv
}

func (s *sim) job(name string) *spec.Job {
	o := s.st.Get(spec.KindJob, name)
	if o == nil {
		return nil
	}
	j, _ := spec.Decode[spec.JobSpec, spec.JobStatus](o)
	return j
}

func nodesOf(ins []*spec.Instance) string {
	var out []string
	for _, in := range ins {
		out = append(out, in.Spec.Node)
	}
	return strings.Join(out, ",")
}

const svc = `
kind: Service
name: web
spec:
  replicas: %d
  run: {exec: "web %s"}
  ports: [http]
  placement: {spread: node}
`

func (s *sim) pool(name string) *spec.Pool {
	s.t.Helper()
	p, err := spec.Decode[spec.PoolSpec, spec.PoolStatus](s.st.Get(spec.KindPool, name))
	if err != nil {
		s.t.Fatal(err)
	}
	return p
}

func TestPool(t *testing.T) {
	s := newSim(t, "pi")
	s.apply(`kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 2
  node: {cpu: 2000, memory: 4096}
  aws: {region: us-east-1, group: workers, secret: aws}
---
kind: Service
name: batch
spec:
  replicas: 3
  placement: {nodes: {pool: cloud}}
  resources: {cpu: 1500}
  run: {exec: sleep, args: ["1000"]}
---
kind: Service
name: big
spec:
  placement: {nodes: {pool: cloud}}
  resources: {cpu: 4000}
  run: {exec: sleep, args: ["1000"]}
`)
	s.tick(time.Second)
	// Three of batch need a machine each, but the pool stops at two; big
	// would fit on none.
	if p := s.pool("cloud"); p.Status.Desired != 2 {
		t.Fatalf("desired %d: %s", p.Status.Desired, p.Status.Message)
	}
	s.tick(time.Minute)
	if p := s.pool("cloud"); p.Status.Desired != 2 || !strings.Contains(p.Status.Message, "at max 2") || !strings.Contains(p.Status.Message, "2 booting") {
		t.Fatalf("desired %d: %s", p.Status.Desired, p.Status.Message)
	}

	// One machine joins; the other never does.
	s.node("cloud-1", map[string]string{"pool": "cloud"})
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/batch")); got != "cloud-1,cloud-1,cloud-1" {
		t.Fatalf("batch on %s", got)
	}
	s.write(store.Delete(spec.KindService, "batch"), store.Delete(spec.KindService, "big"))
	var removing bool
	for range 40 {
		s.tick(time.Minute)
		p := s.pool("cloud")
		if _, ok := p.Status.Removing["cloud-1"]; ok {
			if p.Status.Desired != 1 {
				t.Fatalf("removing with desired %d: the one that never joined is still asked for", p.Status.Desired)
			}
			removing = true
			break
		}
	}
	if !removing {
		t.Fatalf("idle cloud-1 stays: %+v", s.pool("cloud").Status)
	}
	if n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, "cloud-1")); !n.Spec.Drain {
		t.Fatal("cloud-1 isn't draining")
	}
	// The actuator took the machine away and deleted the node.
	s.write(store.Delete(spec.KindNode, "cloud-1"))
	delete(s.seen, "cloud-1")
	s.tick(time.Second)
	if p := s.pool("cloud"); p.Status.Desired != 0 || p.Status.Removing != nil {
		t.Fatalf("after removal: %+v", p.Status)
	}
}

func TestReplicasRollout(t *testing.T) {
	s := newSim(t, "a", "b", "c")
	s.apply(fmt.Sprintf(svc, 2, "v1"))
	s.tick(time.Second)
	ins := s.instances("Service/web")
	if len(ins) != 2 || nodesOf(ins) == "a,a" {
		t.Fatalf("placed on %s", nodesOf(ins))
	}
	for _, in := range ins {
		if in.Spec.Ports["http"] != PortMin || in.Labels["service"] != "web" {
			t.Errorf("instance %s ports %v labels %v", in.Name, in.Spec.Ports, in.Labels)
		}
	}
	s.tick(time.Second)
	if st := s.service("web").Status; st.Ready != 2 || st.Updated != 2 {
		t.Fatalf("status %+v", st)
	}
	// Roll with surge 1: never fewer than 2 ready, never more than 3 live.
	s.apply(fmt.Sprintf(svc, 2, "v2"))
	for i := 0; i < 10; i++ {
		s.tick(time.Second)
		ins := s.instances("Service/web")
		if len(ins) > 3 {
			t.Fatalf("tick %d: %d live", i, len(ins))
		}
	}
	ins = s.instances("Service/web")
	if len(ins) != 2 || ins[0].Spec.Generation != 2 || ins[1].Spec.Generation != 2 {
		t.Fatalf("after rollout: %d live", len(ins))
	}
	if st := s.service("web").Status; st.Updated != 2 || st.Ready != 2 || st.Generation != 2 {
		t.Fatalf("status %+v", st)
	}
	// Scale to 4 on 3 nodes with spread: one can't place.
	s.apply(fmt.Sprintf(svc, 4, "v2"))
	s.tick(time.Second)
	if st := s.service("web").Status; st.Replicas != 3 || !strings.Contains(st.Message, "one per node") {
		t.Fatalf("status %+v", st)
	}
	s.apply(fmt.Sprintf(svc, 1, "v2"))
	s.tick(time.Second)
	s.tick(time.Second)
	if ins := s.instances("Service/web"); len(ins) != 1 {
		t.Fatalf("scaled down to %d", len(ins))
	}
}

func TestMoveToPreferred(t *testing.T) {
	s := newSim(t, "base")
	s.apply(`
kind: Service
name: web
spec:
  run: {exec: web}
  ports: [http]
  placement: {prefer: {spot: "true"}}
`)
	s.tick(time.Second)
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "base" {
		t.Fatalf("on %s", got)
	}
	// The spot machine comes; nothing moves until it's settled.
	s.node("spot", map[string]string{"spot": "true"})
	s.since("spot")
	s.tick(time.Minute)
	if got := nodesOf(s.instances("Service/web")); got != "base" {
		t.Fatalf("moved before the node settled: %s", got)
	}
	s.tick(5 * time.Minute) // starts the extra one on spot
	s.tick(time.Second)     // it's ready: base's stops
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "spot" {
		t.Fatalf("after the move: %s", got)
	}
	if st := s.service("web").Status; st.Moving != "" || st.Replicas != 1 {
		t.Fatalf("status %+v", st)
	}
	// Preempted: back to base. When the machine returns it moves again, even
	// within the hour, since the node is new.
	s.stuck["spot"] = true
	s.tick(time.Minute)
	if got := nodesOf(s.instances("Service/web")); got != "base" {
		t.Fatalf("after the preemption: %s", got)
	}
	delete(s.stuck, "spot")
	s.node("spot", map[string]string{"spot": "true"})
	s.since("spot")
	s.tick(6 * time.Minute)
	s.tick(time.Second)
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "spot" {
		t.Fatalf("after it came back: %s", got)
	}
}

// since makes a node ready from now on, as a newly joined one is.
func (s *sim) since(node string) {
	s.t.Helper()
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, node))
	n.Status.Since = s.now
	b, _ := json.Marshal(n.Status)
	s.write(store.Status(spec.KindNode, node, b))
}

// Everything runs on a until b and c join; once they've settled the
// services spread over the three, one move at a time, and then stay.
func TestRebalance(t *testing.T) {
	s := newSim(t, "a")
	s.apply("kind: Service\nname: web\nspec:\n  replicas: 3\n  run: {exec: web}\n  ports: [http]\n")
	s.apply("kind: Service\nname: pinned\nspec:\n  run: {exec: pinned}\n  rollout: {surge: 0, unavailable: 1}\n")
	for _, name := range []string{"w", "x", "y", "z"} {
		s.apply(fmt.Sprintf("kind: Service\nname: %s\nspec:\n  run: {exec: %s}\n", name, name))
	}
	s.tick(time.Second)
	s.tick(time.Second)
	load := func() map[string]int {
		m := map[string]int{}
		objs, _ := s.st.List(spec.KindService, nil)
		for _, o := range objs {
			for _, in := range s.instances(spec.KindService + "/" + o.Name) {
				m[in.Spec.Node]++
			}
		}
		return m
	}
	if m := load(); m["a"] != 8 {
		t.Fatalf("before b and c: %v", m)
	}
	s.node("b", nil)
	s.since("b")
	s.node("c", nil)
	s.since("c")
	s.tick(time.Minute)
	if m := load(); m["a"] != 8 {
		t.Fatalf("moved before b and c settled: %v", m)
	}
	s.tick(4 * time.Minute)
	for i := range 60 {
		s.tick(5 * time.Second)
		if n := len(s.instances("Service/web")); n > 4 {
			t.Fatalf("tick %d: web has %d live", i, n)
		}
		moving := 0
		objs, _ := s.st.List(spec.KindService, nil)
		for _, o := range objs {
			sv, _ := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
			if sv.Status.Moving != "" {
				moving++
			}
		}
		if moving > 1 {
			t.Fatalf("tick %d: %d moves at once", i, moving)
		}
	}
	web := strings.Split(nodesOf(s.instances("Service/web")), ",")
	sort.Strings(web)
	if got := strings.Join(web, ","); got != "a,b,c" {
		t.Fatalf("web on %s", got)
	}
	if got := nodesOf(s.instances("Service/pinned")); got != "a" {
		t.Fatalf("pinned, with surge 0, moved to %s", got)
	}
	m := load()
	lo, hi := min(m["a"], m["b"], m["c"]), max(m["a"], m["b"], m["c"])
	if hi-lo > 1 || m["a"]+m["b"]+m["c"] != 8 {
		t.Fatalf("load %v", m)
	}
	// At rest: another pass writes nothing.
	v, _ := Load(s.st)
	v.Now, v.Seen = s.now, s.seen
	v.NewID = func() string { s.ids++; return fmt.Sprintf("%05d", s.ids) }
	if ops := Run(v); len(ops) > 0 {
		t.Fatalf("still writing %d ops, the first to %s", len(ops), opName(ops[0]))
	}
}

func TestNodeLossReplaces(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(fmt.Sprintf(svc, 2, "v1"))
	s.tick(time.Second)
	s.tick(time.Second)
	s.stuck["b"] = true
	s.tick(10 * time.Second)
	if len(s.instances("Service/web")) != 2 {
		t.Fatal("replaced before the TTL")
	}
	s.tick(30 * time.Second)
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, "b"))
	if n.Status.Ready {
		t.Fatal("b still ready")
	}
	// The lost one is gone, and with spread there's nowhere for a second.
	ins := s.instances("Service/web")
	if len(ins) != 1 || ins[0].Spec.Node != "a" {
		t.Fatalf("live %s", nodesOf(ins))
	}
	s.node("c", nil)
	s.tick(time.Second)
	if ins := s.instances("Service/web"); nodesOf(ins) != "a,c" && nodesOf(ins) != "c,a" {
		t.Fatalf("live %s", nodesOf(ins))
	}
}

func TestEveryAndDrain(t *testing.T) {
	s := newSim(t)
	s.node("a", map[string]string{"role": "edge"})
	s.node("b", map[string]string{"role": "edge"}, spec.RuntimeExec, spec.RuntimeContainerd)
	s.node("c", nil)
	s.apply(`
kind: Service
name: agent
spec:
  every: true
  run: {exec: "agent v1"}
  ports: ["metrics:9100"]
  placement: {nodes: {role: edge}}
`)
	s.tick(time.Second)
	ins := s.instances("Service/agent")
	if nodesOf(ins) != "a,b" && nodesOf(ins) != "b,a" {
		t.Fatalf("every on %s", nodesOf(ins))
	}
	if ins[0].Spec.Ports["metrics"] != 9100 {
		t.Fatalf("static port %v", ins[0].Spec.Ports)
	}
	s.tick(time.Second)
	// New generation: one node at a time.
	s.apply(strings.Replace(`
kind: Service
name: agent
spec:
  every: true
  run: {exec: "agent v2"}
  ports: ["metrics:9100"]
  placement: {nodes: {role: edge}}
`, "", "", 1))
	s.tick(time.Second)
	old := 0
	for _, in := range s.instances("Service/agent") {
		if in.Spec.Generation == 1 {
			old++
		}
	}
	if old != 1 {
		t.Fatalf("%d old left after the first step, want 1", old)
	}
	for range 4 {
		s.tick(time.Second)
	}
	for _, in := range s.instances("Service/agent") {
		if in.Spec.Generation != 2 {
			t.Fatalf("%s still at generation 1", in.Name)
		}
	}
	// Drain b.
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, "b"))
	n.Spec.Drain = true
	s.write(store.Put(n.Object()))
	s.tick(time.Second)
	if ins := s.instances("Service/agent"); nodesOf(ins) != "a" {
		t.Fatalf("after drain %s", nodesOf(ins))
	}
}

func TestStable(t *testing.T) {
	s := newSim(t, "a", "b", "c")
	doc := `
kind: Service
name: pg
spec:
  replicas: %d
  stable: true
  run: {exec: "postgres %s"}
  ports: ["pg:5432"]
  volumes: [{volume: data, path: /var/lib/pg}]
  rollout: {surge: 0, unavailable: 1}
`
	s.apply(fmt.Sprintf(doc, 3, "16"))
	s.tick(time.Second)
	ins := s.instances("Service/pg")
	if len(ins) != 3 || ins[0].Name != "pg-0" || ins[2].Name != "pg-2" || *ins[2].Spec.Ordinal != 2 {
		t.Fatalf("stable %v", nodesOf(ins))
	}
	where := map[string]string{}
	for _, in := range ins {
		where[in.Name] = in.Spec.Node
	}
	s.tick(time.Second)
	// Roll: one at a time, in place, from pg-2 down.
	s.apply(fmt.Sprintf(doc, 3, "17"))
	s.tick(time.Second)
	if ins := s.instances("Service/pg"); len(ins) != 2 {
		t.Fatalf("%d live during roll, want 2", len(ins))
	}
	for range 10 {
		s.tick(time.Second)
	}
	ins = s.instances("Service/pg")
	if len(ins) != 3 {
		t.Fatalf("%d live after roll", len(ins))
	}
	for _, in := range ins {
		if in.Spec.Generation != 2 || where[in.Name] != in.Spec.Node {
			t.Fatalf("%s gen %d on %s, was on %s", in.Name, in.Spec.Generation, in.Spec.Node, where[in.Name])
		}
	}
	// Its node goes down: pg-1 waits, it isn't moved.
	s.stuck[where["pg-1"]] = true
	s.tick(time.Minute)
	if len(s.instances("Service/pg")) != 2 {
		t.Fatal("pg-1 moved")
	}
	o := s.st.Get(spec.KindInstance, "pg-1")
	pg1, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
	if pg1.Status.Phase != spec.PhaseLost || pg1.Spec.Desired != spec.DesiredRun {
		t.Fatalf("pg-1 %s %s", pg1.Status.Phase, pg1.Spec.Desired)
	}
	// Back: the node agent runs it again where it was.
	delete(s.stuck, where["pg-1"])
	s.node(where["pg-1"], nil)
	s.tick(time.Second)
	if len(s.instances("Service/pg")) != 3 {
		t.Fatal("pg-1 didn't come back")
	}
	s.apply(fmt.Sprintf(doc, 2, "17"))
	s.tick(time.Second)
	s.tick(time.Second)
	if s.st.Get(spec.KindInstance, "pg-2") != nil || len(s.instances("Service/pg")) != 2 {
		t.Fatal("pg-2 not removed")
	}
}

func TestJobRetries(t *testing.T) {
	s := newSim(t, "a")
	s.fail["migrate"] = true
	s.apply(`
kind: Job
name: migrate
spec:
  run: {exec: migrate}
  retries: 2
  backoff: 10s
`)
	s.tick(time.Second)
	if j := s.job("migrate"); j.Status.Attempts != 1 {
		t.Fatalf("status %+v", j.Status)
	}
	s.tick(time.Second) // fails now
	s.tick(time.Second)
	if j := s.job("migrate"); j.Status.Attempts != 1 || !strings.Contains(j.Status.Message, "next at") {
		t.Fatalf("backoff %+v", j.Status)
	}
	s.tick(10 * time.Second)
	s.tick(time.Second)
	s.tick(20 * time.Second)
	s.tick(time.Second)
	if j := s.job("migrate"); j.Status.Phase != spec.JobFailed || j.Status.Attempts != 3 {
		t.Fatalf("after retries %+v", j.Status)
	}
	// A new spec runs it again.
	delete(s.fail, "migrate")
	s.apply("kind: Job\nname: migrate\nspec: {run: {exec: migrate --fixed}}")
	s.tick(time.Second)
	s.tick(time.Second)
	s.tick(time.Second)
	if j := s.job("migrate"); j.Status.Phase != spec.JobSucceeded || j.Status.Attempts != 1 || j.Status.Generation != 2 {
		t.Fatalf("rerun %+v", j.Status)
	}
}

func TestJobEvery(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply("kind: Job\nname: prune\nspec: {every: true, run: {exec: prune}}")
	s.tick(time.Second)
	s.tick(time.Second)
	s.tick(time.Second)
	if j := s.job("prune"); j.Status.Phase != spec.JobSucceeded || j.Status.Attempts != 2 {
		t.Fatalf("every %+v", j.Status)
	}
}

func TestJobEveryTwoAtOnce(t *testing.T) {
	s := newSim(t, "a", "b", "c", "d", "e")
	s.hold["patch"] = true
	s.apply("kind: Job\nname: patch\nspec: {every: true, parallel: 2, run: {exec: patch}}")
	for range 3 {
		s.tick(time.Second)
	}
	if n := len(s.instances("Job/patch")); n != 2 {
		t.Fatalf("started %d", n)
	}
	s.hold["patch"] = false
	for range 12 {
		s.tick(time.Second)
		if n := len(s.instances("Job/patch")); n > 2 {
			t.Fatalf("running %d", n)
		}
	}
	if st := s.job("patch").Status; st.Phase != spec.JobSucceeded || st.Attempts != 5 {
		t.Fatalf("%+v", st)
	}
}

func TestJobEveryParallel(t *testing.T) {
	s := newSim(t, "b", "c", "d")
	s.hold["patch"] = true
	s.apply("kind: Job\nname: patch\nspec: {every: true, parallel: 1, retries: 0, run: {exec: patch}}")
	s.tick(time.Second)
	s.node("a", nil)
	s.tick(time.Second)
	if ins := s.instances("Job/patch"); len(ins) != 1 || ins[0].Spec.Node != "b" {
		t.Fatalf("not serialized: %+v", s.job("patch").Status)
	}
	s.hold["patch"] = false
	s.fail["patch"] = true
	for range 6 {
		s.tick(time.Second)
	}
	if st := s.job("patch").Status; st.Phase != spec.JobFailed || st.Attempts != 2 {
		t.Fatalf("did not stop on failure: %+v", st)
	}
}
func TestSchedule(t *testing.T) {
	s := newSim(t, "a")
	s.apply(`
kind: Schedule
name: backup
spec:
  cron: "*/5 * * * *"
  keep: 2
  job: {run: {exec: backup}}
`)
	s.tick(time.Second)
	sc, _ := spec.Decode[spec.ScheduleSpec, spec.ScheduleStatus](s.st.Get(spec.KindSchedule, "backup"))
	if !sc.Status.Next.Equal(time.Date(2026, 3, 1, 12, 5, 0, 0, time.UTC)) {
		t.Fatalf("next %s", sc.Status.Next)
	}
	for range 4 {
		s.tick(5 * time.Minute)
		s.tick(time.Second)
		s.tick(time.Second)
	}
	jobs, _ := s.st.List(spec.KindJob, nil)
	if len(jobs) != 2 {
		t.Fatalf("%d jobs kept", len(jobs))
	}
	j, _ := spec.Decode[spec.JobSpec, spec.JobStatus](jobs[1])
	if j.Owner != "Schedule/backup" || j.Status.Phase != spec.JobSucceeded || j.Labels["schedule"] != "backup" {
		t.Fatalf("job %+v", j)
	}
	// Deleting the schedule takes its jobs, then their instances.
	s.write(store.Delete(spec.KindSchedule, "backup"))
	s.tick(time.Second)
	s.tick(time.Second)
	jobs, _ = s.st.List(spec.KindJob, nil)
	ins, _ := s.st.List(spec.KindInstance, nil)
	if len(jobs) != 0 || len(ins) != 0 {
		t.Fatalf("%d jobs and %d instances left", len(jobs), len(ins))
	}
}

// A schedule's job with every runs once on each node that fits.
func TestScheduleEvery(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(`
kind: Schedule
name: backup
spec:
  cron: "*/5 * * * *"
  job: {every: true, run: {exec: backup}}
`)
	s.tick(time.Second)
	s.tick(5 * time.Minute)
	s.tick(time.Second)
	ins, _ := s.st.List(spec.KindInstance, nil)
	nodes := map[string]bool{}
	for _, o := range ins {
		in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		nodes[in.Spec.Node] = true
	}
	if len(ins) != 2 || !nodes["a"] || !nodes["b"] {
		t.Fatalf("%d instances on %v", len(ins), nodes)
	}
	s.tick(time.Second)
	s.tick(time.Second)
	jobs, _ := s.st.List(spec.KindJob, nil)
	if j, _ := spec.Decode[spec.JobSpec, spec.JobStatus](jobs[0]); len(jobs) != 1 || j.Status.Phase != spec.JobSucceeded {
		t.Fatalf("jobs %d, %+v", len(jobs), j.Status)
	}
}

func TestScheduleForbid(t *testing.T) {
	s := newSim(t, "a")
	s.stuck["a"] = false
	s.apply(`
kind: Schedule
name: slow
spec:
  cron: "* * * * *"
  job: {run: {exec: slow}, ports: ["p:1"], placement: {nodes: {never: x}}}
`)
	s.tick(time.Second)
	s.tick(time.Minute)
	s.tick(time.Minute)
	sc, _ := spec.Decode[spec.ScheduleSpec, spec.ScheduleStatus](s.st.Get(spec.KindSchedule, "slow"))
	if !strings.Contains(sc.Status.Message, "still running") {
		t.Fatalf("status %+v", sc.Status)
	}
	if jobs, _ := s.st.List(spec.KindJob, nil); len(jobs) != 1 {
		t.Fatalf("%d jobs", len(jobs))
	}
}

func TestRuntimeAndResources(t *testing.T) {
	s := newSim(t)
	s.node("mac", nil, spec.RuntimeExec, spec.RuntimeContainer)
	s.node("pi", nil, spec.RuntimeExec)
	s.apply(`
kind: Service
name: img
spec:
  replicas: 2
  run: {image: registry.example.com/img:1}
  resources: {memory: 100}
`)
	s.tick(time.Second)
	ins := s.instances("Service/img")
	if nodesOf(ins) != "mac,mac" {
		t.Fatalf("image placed on %s", nodesOf(ins))
	}
	// Memory: a node with 150 MiB takes one.
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, "mac"))
	n.Status.Memory = 150
	s.write(store.Put(n.Object()))
	s.apply("kind: Service\nname: big\nspec: {replicas: 1, run: {image: x}, resources: {memory: 100}}")
	s.tick(time.Second)
	if st := s.service("big").Status; !strings.Contains(st.Message, "not enough memory") || !strings.Contains(st.Message, "no container runtime") {
		t.Fatalf("status %+v", st)
	}
}

// An instance kept through a scale is of an older generation with the
// service's template, which the cache answers for on every pass after the
// first. A change of the template after that still replaces it.
func TestScaledThenChangedRollsOut(t *testing.T) {
	s := newSim(t, "a", "b", "c", "d")
	s.apply(fmt.Sprintf(svc, 2, "v1"))
	s.tick(time.Second)
	s.tick(time.Second)
	first := map[string]bool{}
	for _, in := range s.instances("Service/web") {
		first[in.Name] = true
	}
	s.apply(fmt.Sprintf(svc, 3, "v1"))
	for range 5 {
		s.tick(time.Second)
	}
	ins := s.instances("Service/web")
	if len(ins) != 3 {
		t.Fatalf("scaled to %d", len(ins))
	}
	kept := 0
	for _, in := range ins {
		if first[in.Name] && in.Spec.Generation == 1 {
			kept++
		}
	}
	if kept != 2 {
		t.Fatalf("a scale kept %d of the first 2", kept)
	}
	s.apply(fmt.Sprintf(svc, 3, "v2"))
	for range 15 {
		s.tick(time.Second)
	}
	ins = s.instances("Service/web")
	if len(ins) != 3 {
		t.Fatalf("%d live after the rollout", len(ins))
	}
	for _, in := range ins {
		if in.Spec.Generation != 3 || first[in.Name] {
			t.Fatalf("%s is still generation %d", in.Name, in.Spec.Generation)
		}
	}
}
