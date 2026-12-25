package ctrl

import (
	"fmt"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestStableRollbackNeverReady(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		unavailable, minAvailable int
	}{
		{"unavailable", 1, 0},
		{"minAvailable", 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSim(t, "a", "b", "c")
			policy := fmt.Sprintf("  stable: true\n  minAvailable: %d\n  rollout: {surge: 0, unavailable: %d}\n", tc.minAvailable, tc.unavailable)
			good := fmt.Sprintf(svc, 3, "v1") + policy
			s.apply(good)
			s.tick(time.Second)
			s.tick(time.Second)

			// web-2 takes the update. web-1 starts but never passes its probe.
			s.apply(fmt.Sprintf(svc, 3, "v2") + policy)
			for range 4 {
				s.tick(time.Second)
			}
			bad := s.instance("web-1")
			if bad.Spec.Generation != 2 || bad.Status.Phase != spec.PhasePending {
				t.Fatalf("web-1: generation %d, phase %s", bad.Spec.Generation, bad.Status.Phase)
			}
			bad.Status.Phase = spec.PhaseRunning
			s.write(store.Status(spec.KindInstance, bad.Name, bad.Object().Status))
			s.tick(time.Minute)
			if st := s.service("web").Status; st.Ready != 2 || st.Updated != 2 || st.Replicas != 3 {
				t.Fatalf("before rollback: %+v", st)
			}

			// The ready, higher ordinal must wait, not block recovery of web-1.
			s.apply(good)
			s.tick(time.Second)
			in := s.instance(bad.Name)
			if in.Spec.Desired != spec.DesiredStop || in.Status.Phase != spec.PhaseRunning || in.Spec.Generation != 2 {
				t.Fatalf("web-1 before replacement: desired %s, phase %s, generation %d", in.Spec.Desired, in.Status.Phase, in.Spec.Generation)
			}
			for i := range 5 {
				if st := s.service("web").Status; st.Ready < 2 {
					t.Fatalf("rollback tick %d: %+v", i, st)
				}
				s.tick(time.Second)
			}
			if st := s.service("web").Status; st.Ready != 3 || st.Updated != 3 || st.Replicas != 3 || st.Message != "" {
				t.Fatalf("after rollback: %+v", st)
			}
			in = s.instance(bad.Name)
			if in.Spec.Node != bad.Spec.Node || in.Spec.Ordinal == nil || *in.Spec.Ordinal != 1 {
				t.Fatalf("web-1 lost its place on %s", bad.Spec.Node)
			}
			if in.Spec.Generation != 3 || !sameTemplate(in, s.service("web")) {
				t.Fatalf("web-1 after rollback: generation %d, exec %q", in.Spec.Generation, in.Spec.Template.Run.Exec)
			}
		})
	}
}
