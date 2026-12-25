package ctrl

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func budgetDrain(t *testing.T, s *sim, node string) {
	t.Helper()
	n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.st.Get(spec.KindNode, node))
	if err != nil {
		t.Fatal(err)
	}
	n.Spec.Drain = true
	s.write(store.Put(n.Object()))
}

func TestBudgetDrainSurgesAndWaitsForMinReady(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(fmt.Sprintf(svc, 2, "v1") + "  minAvailable: 2\n  rollout: {minReady: 5s}\n")
	s.tick(time.Second)
	s.tick(time.Second)
	s.tick(5 * time.Second)
	budgetDrain(t, s, "a")
	s.tick(time.Second)
	if st := s.service("web").Status; st.Ready != 2 || !strings.Contains(st.Message, "minAvailable 2") || !strings.Contains(st.Message, "node draining") {
		t.Fatal(st)
	}
	s.node("c", nil)
	s.tick(time.Second)
	s.tick(time.Second)
	s.tick(4 * time.Second)
	if st := s.service("web").Status; st.Replicas != 3 || st.Ready != 2 || !strings.Contains(st.Message, "minAvailable") {
		t.Fatal(st)
	}
	s.tick(time.Second)
	if st := s.service("web").Status; st.Message != "" || st.Ready != 2 || nodesOf(s.instances("Service/web")) != "b,c" {
		t.Fatal(st)
	}
}

func TestBudgetLossBeforeDrain(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(fmt.Sprintf(svc, 2, "v1") + "  minAvailable: 1\n")
	s.tick(time.Second)
	s.tick(time.Second)
	// The instance on a sorts first. The one on b must already be discounted.
	budgetDrain(t, s, "a")
	s.stuck["b"] = true
	s.tick(time.Minute)
	if st := s.service("web").Status; st.Ready != 1 || nodesOf(s.instances("Service/web")) != "a" || !strings.Contains(st.Message, "minAvailable") {
		t.Fatal(st)
	}
	s.node("c", nil)
	s.tick(time.Second)
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "c" {
		t.Fatal(got)
	}
}

func TestBudgetDrainAndRolloutShareAllowance(t *testing.T) {
	s := newSim(t, "a", "b", "c", "d")
	const policy = "  minAvailable: 2\n  rollout: {surge: 0, unavailable: 3}\n"
	s.apply(fmt.Sprintf(svc, 3, "v1") + policy)
	s.tick(time.Second)
	s.tick(time.Second)
	budgetDrain(t, s, "a")
	budgetDrain(t, s, "b")
	s.apply(fmt.Sprintf(svc, 3, "v2") + policy)
	s.tick(time.Second)
	if st := s.service("web").Status; st.Ready != 2 || st.Updated != 1 || !strings.Contains(st.Message, "minAvailable") {
		t.Fatal(st)
	}
}

func TestBudgetInPlaceFallback(t *testing.T) {
	for _, floor := range []int{0, 2} {
		s := newSim(t, "a", "b")
		policy := fmt.Sprintf("  minAvailable: %d\n", floor)
		s.apply(fmt.Sprintf(svc, 2, "v1") + policy)
		s.tick(time.Second)
		s.tick(time.Second)
		s.apply(fmt.Sprintf(svc, 2, "v2") + policy)
		s.tick(time.Second)
		st := s.service("web").Status
		if floor == 0 {
			if st.Ready != 1 || st.Message != "" {
				t.Fatalf("default fallback: %+v", st)
			}
			continue
		}
		if st.Ready != 2 || !strings.Contains(st.Message, "minAvailable") {
			t.Fatal(st)
		}
		s.node("c", nil)
		for range 5 {
			s.tick(time.Second)
			if st := s.service("web").Status; st.Ready < floor {
				t.Fatal(st)
			}
		}
		if st := s.service("web").Status; st.Updated != 2 || st.Message != "" {
			t.Fatal(st)
		}
	}
}

func TestBudgetStableScaleAndRoll(t *testing.T) {
	s := newSim(t, "a", "b", "c")
	const policy = "  stable: true\n  minAvailable: 2\n"
	s.apply(fmt.Sprintf(svc, 3, "v1") + policy)
	s.tick(time.Second)
	s.tick(time.Second)
	// Scale-down removes ordinal 2, not permission to roll ordinal 1 too.
	s.apply(fmt.Sprintf(svc, 2, "v2") + policy)
	s.tick(time.Second)
	if st := s.service("web").Status; st.Ready != 2 || st.Replicas != 2 || !strings.Contains(st.Message, "minAvailable") {
		t.Fatal(st)
	}
	s.apply(fmt.Sprintf(svc, 2, "v2") + "  stable: true\n  minAvailable: 1\n")
	for range 5 {
		s.tick(time.Second)
		if st := s.service("web").Status; st.Ready < 1 {
			t.Fatal(st)
		}
	}
	if st := s.service("web").Status; st.Ready != 2 || st.Updated != 2 || st.Message != "" {
		t.Fatal(st)
	}
}

func TestBudgetMaintenance(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(fmt.Sprintf(svc, 2, "v1") + "  minAvailable: 2\n")
	s.tick(time.Second)
	s.tick(time.Second)
	s.apply(maintenanceJob)
	tick := func() *spec.Job { return maintenanceTick(t, s, time.Second, 3) }
	if st := tick().Status; st.Attempts != 0 || !strings.Contains(st.Message, "minAvailable 2") {
		t.Fatal(st)
	}
	s.apply(fmt.Sprintf(svc, 2, "v1") + "  minAvailable: 1\n")
	tick()
	if st := tick().Status; st.Maintenance.Stage != "update" || st.Maintenance.Target != "b" {
		t.Fatal(st)
	}
	s.hold["patch"] = true
	budgetDrain(t, s, "a")
	tick()
	if st := s.service("web").Status; st.Ready != 2 || !strings.Contains(st.Message, "minAvailable 1") {
		t.Fatal(st)
	}
}
