package ctrl

import (
	"errors"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestFailureDomainStopConflict(t *testing.T) {
	for _, cause := range []string{"drain", "lost", "deleted"} {
		t.Run(cause, func(t *testing.T) {
			s := newSim(t)
			s.node("a", map[string]string{"rack": "east"})
			s.node("b", map[string]string{"rack": "east"})
			s.apply(`kind: Service
name: web
spec:
  placement: {failureDomain: rack}
  run: {exec: web}
`)
			s.tick(time.Second)
			s.tick(time.Second)
			old := s.instances("Service/web")[0]
			if cause == "drain" {
				s.drain("a", true)
			} else if cause == "deleted" {
				s.write(store.Delete(spec.KindNode, "a"))
			} else {
				s.seen["a"] = s.now.Add(-time.Minute)
			}
			v, errs := Load(s.st)
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			v.Now, v.Seen = s.now, s.seen
			ops := Run(v)
			// An agent report beats the stop. Other writes in the batch still land.
			s.write(store.Status(spec.KindInstance, old.Name, old.StatusJSON()))
			s.idx++
			r := s.st.Apply(s.idx, store.Encode(&store.Batch{Ops: ops, Time: s.now}))
			if err := r.(*store.Result).Err(); !errors.Is(err, store.ErrConflict) {
				t.Fatalf("stop: %v, want version conflict", err)
			}
			if got := nodesOf(s.instances("Service/web")); got != "a" {
				t.Fatalf("after conflict: %s, want only a", got)
			}

			s.stuck["a"] = true
			s.tick(time.Second) // retry the stop
			if cause == "drain" {
				s.tick(time.Second) // stop committed, agent hasn't answered
				s.stuck["a"] = false
			}
			if got := nodesOf(s.instances("Service/web")); got != "" {
				t.Fatalf("reused rack before observing a terminal status: %s", got)
			}
			s.tick(time.Second)
			if got := nodesOf(s.instances("Service/web")); got != "b" {
				t.Fatalf("after terminal status: %s, want b", got)
			}
		})
	}
}
