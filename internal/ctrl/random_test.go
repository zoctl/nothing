package ctrl

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// check is what holds after every tick, whatever was asked of the cluster.
func (s *sim) check(step string) {
	s.t.Helper()
	objs, _ := s.st.List(spec.KindInstance, nil)
	ports := map[string]string{} // node:port -> instance
	perOwner := map[string]int{}
	for _, o := range objs {
		in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if in.Spec.Desired != spec.DesiredRun || in.Status.Terminal() {
			continue
		}
		perOwner[in.Owner]++
		for name, p := range in.Spec.Ports {
			key := fmt.Sprintf("%s:%d", in.Spec.Node, p)
			if other, ok := ports[key]; ok {
				s.t.Fatalf("%s: %s and %s both have port %d on %s (%s)", step, other, in.Name, p, in.Spec.Node, name)
			}
			ports[key] = in.Name
		}
	}
	svcs, _ := s.st.List(spec.KindService, nil)
	for _, o := range svcs {
		sv, _ := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
		if sv.Spec.Every {
			continue
		}
		surge, _, _ := sv.Spec.RolloutPolicy()
		if n, most := perOwner[sv.Ref()], sv.Spec.ReplicaCount()+surge; n > most {
			s.t.Fatalf("%s: %s has %d live instances, at most %d", step, sv.Ref(), n, most)
		}
	}
}

// settled runs ticks with nothing else going on and wants the controllers
// to come to rest: every service at its replicas (or as many as there are
// nodes for, spread one per node), all running the current template, on nodes
// that take work, and then no more writes.
func (s *sim) settled(step string) {
	s.t.Helper()
	for range 60 {
		s.tick(5 * time.Second)
		s.check(step)
	}
	usable := 0
	nodes, _ := s.st.List(spec.KindNode, nil)
	ok := map[string]bool{}
	for _, o := range nodes {
		n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if n.Status.Ready && !n.Spec.Drain && !n.Spec.Unschedulable {
			usable++
			ok[n.Name] = true
		}
	}
	svcs, _ := s.st.List(spec.KindService, nil)
	for _, o := range svcs {
		sv, _ := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
		live := s.instances(sv.Ref())
		want := min(sv.Spec.ReplicaCount(), usable)
		if sv.Spec.Every {
			want = usable
		}
		on := map[string]bool{}
		for _, in := range live {
			if !sameTemplate(in, sv) && in.Spec.Generation != sv.Generation {
				s.t.Fatalf("%s: %s is generation %d of %s, which is at %d: %s", step, in.Name, in.Spec.Generation, sv.Ref(), sv.Generation, sv.Status.Message)
			}
			if on[in.Spec.Node] {
				s.t.Fatalf("%s: two of %s on %s", step, sv.Ref(), in.Spec.Node)
			}
			on[in.Spec.Node] = true
		}
		// Cordoned nodes keep what they run, so there may be more places
		// than usable nodes; never fewer instances than those allow.
		if len(live) < want || len(live) > sv.Spec.ReplicaCount() && !sv.Spec.Every {
			s.t.Fatalf("%s: %s has %d live on %s, want %d (%d usable nodes): %s", step, sv.Ref(), len(live), nodesOf(live), want, usable, sv.Status.Message)
		}
	}
	if o := s.st.Get(spec.KindJob, "task"); o != nil {
		j, _ := spec.Decode[spec.JobSpec, spec.JobStatus](o)
		if live := s.instances(j.Ref()); len(live) > 0 || j.Status.Phase != spec.JobSucceeded && j.Status.Phase != spec.JobFailed {
			s.t.Fatalf("%s: the job is %q with %d live: %+v", step, j.Status.Phase, len(live), j.Status)
		}
	}
	// At rest: another tick writes nothing.
	v, _ := Load(s.st)
	v.Now, v.Seen = s.now, s.seen
	v.NewID = func() string { s.ids++; return fmt.Sprintf("%05d", s.ids) }
	if ops := Run(v); len(ops) > 0 {
		s.t.Fatalf("%s: settled, and the controllers still write %d ops, the first to %s", step, len(ops), opName(ops[0]))
	}
}

func opName(op store.Op) string {
	if op.Object != nil {
		return op.Type + " " + op.Object.Kind + "/" + op.Object.Name
	}
	return op.Type + " " + op.Kind + "/" + op.Name
}

// back is a node answering again: its heartbeat makes it ready, as the
// servers do when one comes in.
func (s *sim) back(name string) {
	delete(s.stuck, name)
	s.seen[name] = s.now
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, name))
	if !n.Status.Ready {
		n.Status.Ready, n.Status.Since, n.Status.Message = true, s.now, ""
		s.write(store.Put(n.Object()))
	}
}

// Random changes to a small cluster (services made, scaled, rolled and
// deleted; nodes lost, back, cordoned and drained), with the controllers
// run between them, never break what check wants; left alone they settle.
//
// NOTHING_SEEDS=3000 tries that many seeds instead of the few a normal run
// has time for.
func TestRandomChanges(t *testing.T) {
	seeds := uint64(3)
	if n, err := strconv.ParseUint(os.Getenv("NOTHING_SEEDS"), 10, 64); err == nil {
		seeds = n
	}
	for seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 7))
			names := []string{"a", "b", "c", "d"}
			s := newSim(t, names...)
			version := 0
			for step := range 60 {
				what := fmt.Sprintf("seed %d step %d", seed, step)
				switch r.IntN(11) {
				case 0, 1:
					version++
					n := r.IntN(3)
					name := fmt.Sprintf("s%d", n)
					// A static port of its own some of the time: two services
					// after one port is a clash no controller can settle.
					static := ""
					if r.IntN(3) == 0 {
						static = fmt.Sprintf(", {name: fixed, port: %d}", 8000+n)
					}
					s.apply(fmt.Sprintf("kind: Service\nname: %s\nspec:\n  replicas: %d\n  run: {exec: \"run %d\"}\n  ports: [http%s]\n  placement: {spread: node}\n",
						name, 1+r.IntN(4), version, static))
				case 2:
					name := fmt.Sprintf("s%d", r.IntN(3))
					if s.st.Get(spec.KindService, name) != nil {
						s.write(store.Delete(spec.KindService, name))
					}
				case 3:
					s.stuck[names[r.IntN(len(names))]] = true
				case 4:
					s.back(names[r.IntN(len(names))])
				case 5:
					o := s.st.Get(spec.KindNode, names[r.IntN(len(names))])
					n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
					n.Spec.Unschedulable, n.Spec.Drain = r.IntN(2) == 0, r.IntN(3) == 0
					s.write(store.Put(n.Object()))
				case 6:
					s.apply(fmt.Sprintf("kind: Service\nname: every\nspec:\n  every: true\n  run: {exec: \"agent %d\"}\n", r.IntN(2)))
				case 7:
					version++
					s.apply(fmt.Sprintf("kind: Service\nname: db\nspec:\n  replicas: %d\n  stable: true\n  run: {exec: \"db %d\"}\n  ports: [\"pg:5432\"]\n  placement: {spread: node}\n", 1+r.IntN(3), version))
				case 8:
					owner := []string{"s0", "s1", "s2", "db", "every", "task"}[r.IntN(6)]
					if s.fail[owner] = !s.fail[owner]; !s.fail[owner] {
						delete(s.fail, owner)
					}
				case 9:
					version++
					s.apply(fmt.Sprintf("kind: Job\nname: task\nspec:\n  run: {exec: \"task %d\"}\n  retries: %d\n  backoff: 5s\n", version, r.IntN(3)))
				}
				for range 1 + r.IntN(4) {
					s.tick(time.Duration(1+r.IntN(20)) * time.Second)
					s.check(what)
				}
			}
			// Everything back, schedulable and working, and left alone.
			clear(s.fail)
			for _, n := range names {
				s.back(n)
				o := s.st.Get(spec.KindNode, n)
				nd, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
				nd.Spec = spec.NodeSpec{}
				s.write(store.Put(nd.Object()))
			}
			s.settled(fmt.Sprintf("seed %d", seed))
		})
	}
}
