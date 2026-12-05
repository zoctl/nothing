package ctrl

import (
	"fmt"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// A new generation that has nowhere to surge to (its static port, or its
// one-per-node spread, is held on every node by the instances it replaces)
// still rolls: one old instance makes room at a time.
func TestRollsWithNowhereToSurge(t *testing.T) {
	for name, doc := range map[string]string{
		"static port": "kind: Service\nname: web\nspec:\n  replicas: %d\n  run: {exec: \"web %s\"}\n  ports: [{name: http, port: 8080}]\n",
		"spread":      "kind: Service\nname: web\nspec:\n  replicas: %d\n  run: {exec: \"web %s\"}\n  placement: {spread: node}\n",
	} {
		for _, nodes := range [][]string{{"a"}, {"a", "b", "c"}} {
			t.Run(fmt.Sprintf("%s on %d", name, len(nodes)), func(t *testing.T) {
				s := newSim(t, nodes...)
				s.apply(fmt.Sprintf(doc, len(nodes), "v1"))
				s.tick(time.Second)
				s.tick(time.Second)
				if st := s.service("web").Status; st.Ready != len(nodes) {
					t.Fatalf("status %+v", st)
				}
				s.apply(fmt.Sprintf(doc, len(nodes), "v2"))
				for i := range 20 {
					s.tick(time.Second)
					// Never more than one short of replicas on the way.
					if st := s.service("web").Status; i > 0 && st.Ready < len(nodes)-1 {
						t.Fatalf("tick %d: %d ready of %d", i, st.Ready, len(nodes))
					}
				}
				st := s.service("web").Status
				if st.Updated != len(nodes) || st.Ready != len(nodes) || st.Replicas != len(nodes) {
					t.Fatalf("after 20 ticks: %+v", st)
				}
			})
		}
	}
}

const stableDB = "kind: Service\nname: db\nspec:\n  stable: true\n  run: {exec: db}\n  ports: [\"pg:5432\"]\n"

func (s *sim) drain(node string, on bool) {
	s.t.Helper()
	n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, node))
	if err != nil {
		s.t.Fatal(err)
	}
	n.Spec.Drain = on
	s.write(store.Put(n.Object()))
}

func (s *sim) instance(name string) *spec.Instance {
	s.t.Helper()
	in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](s.st.Get(spec.KindInstance, name))
	if err != nil {
		s.t.Fatal(err)
	}
	return in
}

// A drained node's stable instance stays stopped until the drain is over,
// instead of being started and stopped again on every pass.
func TestStableStaysDownWhileDraining(t *testing.T) {
	s := newSim(t, "a")
	s.apply(stableDB)
	s.tick(time.Second)
	s.tick(time.Second)
	s.drain("a", true)
	s.tick(time.Second)
	s.tick(time.Second)
	for i := range 5 {
		s.tick(time.Second)
		if in := s.instance("db-0"); in.Spec.Desired != spec.DesiredStop || in.Status.Phase != spec.PhaseStopped {
			t.Fatalf("tick %d of the drain: desired %s, phase %s", i, in.Spec.Desired, in.Status.Phase)
		}
	}
	s.drain("a", false)
	s.tick(time.Second)
	s.tick(time.Second)
	if in := s.instance("db-0"); !in.Status.Ready {
		t.Fatalf("after the drain: desired %s, phase %s", in.Spec.Desired, in.Status.Phase)
	}
}

// A node drained and then rebooted, before its stable instance had
// stopped, leaves it lost and asked to stop. It starts again once the node
// is back and takes work.
func TestStableComesBackAfterADrainAndAReboot(t *testing.T) {
	s := newSim(t, "a")
	s.apply(stableDB)
	s.tick(time.Second)
	s.tick(time.Second)
	s.stuck["a"] = true // the agent stops answering as the drain lands
	s.drain("a", true)
	s.tick(time.Second)
	if in := s.instance("db-0"); in.Spec.Desired != spec.DesiredStop {
		t.Fatalf("drained: desired %s", in.Spec.Desired)
	}
	s.tick(time.Minute)
	if in := s.instance("db-0"); in.Status.Phase != spec.PhaseLost {
		t.Fatalf("node down: phase %s", in.Status.Phase)
	}
	s.back("a")
	s.drain("a", false)
	for range 3 {
		s.tick(time.Second)
	}
	if in := s.instance("db-0"); !in.Status.Ready {
		t.Fatalf("node back: desired %s, phase %s, %s", in.Spec.Desired, in.Status.Phase, s.service("db").Status.Message)
	}
}

// A stable instance waiting for its node keeps its place there: a new
// ordinal placed as the node comes back doesn't take its static port, or
// its turn under a one-per-node spread.
func TestStableKeepsItsPlaceWhileLost(t *testing.T) {
	doc := "kind: Service\nname: db\nspec:\n  stable: true\n  replicas: %d\n  run: {exec: db}\n  ports: [\"pg:5432\"]\n  placement: {spread: node}\n"
	s := newSim(t, "a")
	s.apply(fmt.Sprintf(doc, 1))
	s.tick(time.Second)
	s.tick(time.Second)
	s.stuck["a"] = true
	s.tick(time.Minute)
	if in := s.instance("db-0"); in.Status.Phase != spec.PhaseLost || in.Spec.Desired != spec.DesiredRun {
		t.Fatalf("node down: desired %s, phase %s", in.Spec.Desired, in.Status.Phase)
	}
	// The node is back and, before its agent has said anything about
	// db-0, the service grows.
	s.back("a")
	s.apply(fmt.Sprintf(doc, 2))
	v, _ := Load(s.st)
	v.Now, v.Seen = s.now, s.seen
	if ops := Run(v); len(ops) > 0 {
		s.write(ops...)
	}
	if o := s.st.Get(spec.KindInstance, "db-1"); o != nil {
		t.Fatalf("db-1 went to %s, where db-0 is about to run again", s.instance("db-1").Spec.Node)
	}
	if msg := s.service("db").Status.Message; msg == "" {
		t.Fatal("no word on why db-1 has no node")
	}
}
