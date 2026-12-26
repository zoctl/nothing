package ctrl

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func priorityService(name, class string) string {
	return fmt.Sprintf(`kind: Service
name: %s
spec:
  priorityClass: %q
  run: {exec: work}
  ports: [{name: web, port: 8000}]
`, name, class)
}

func TestServicePriority(t *testing.T) {
	if _, err := spec.ParseYAML([]byte(priorityService("bad", "urgent"))); err == nil {
		t.Fatal("accepted unknown priority")
	}
	s := newSim(t, "n")
	for name, class := range map[string]string{"a": "low", "b": "", "c": "normal", "d": "high", "e": "high"} {
		s.apply(priorityService(name, class))
	}
	v, _ := Load(s.st)
	if got := v.serviceOrder(); !slices.Equal(got, []string{"d", "e", "b", "c", "a"}) {
		t.Fatalf("order: %v", got)
	}
	s.tick(time.Second)
	s.tick(time.Second)
	live := s.instances("Service/d")
	if len(live) != 1 || !live[0].Status.Ready || !unplaced(s.service("a").Status.Message) {
		t.Fatal("first high priority service didn't claim the port")
	}
	s.apply(priorityService("d", "low"))
	for range 3 {
		s.tick(time.Second)
	}
	if got := s.instances("Service/d"); len(got) != 1 || got[0].UID != live[0].UID || !spec.RolloutReady(s.service("d")) || len(s.instances("Service/e")) != 0 {
		t.Fatal("class change replaced or preempted running work")
	}
	s.node("next", nil)
	s.tick(time.Second)
	if nodesOf(s.instances("Service/e")) != "next" {
		t.Fatal("new capacity didn't go to waiting high priority Service")
	}
}

func TestServicePriorityRecovery(t *testing.T) {
	s := newSim(t, "a", "b")
	s.apply(priorityService("first", "normal"))
	s.apply(priorityService("last", "high"))
	s.tick(time.Second)
	s.tick(time.Second)
	s.node("spare", nil)
	v, _ := Load(s.st)
	losses := SimulateLoss(v, []string{"a", "b"})
	if len(losses) != 2 || losses[0].Name != "last" || !slices.Equal(losses[0].Placed, []string{"spare"}) || losses[1].Name != "first" || losses[1].Unplaced != 1 {
		t.Fatalf("recovery: %+v", losses)
	}
}

func TestServicePriorityPool(t *testing.T) {
	// First-fit needs three machines for 4,4,6,6 but only two for 6,6,4,4.
	for class, want := range map[string]int{"normal": 3, "high": 2} {
		s := newSim(t)
		s.apply(`kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 5
  node: {cpu: 1000}
  aws: {region: us-east-1, group: workers, secret: aws}
`)
		for name, cpu := range map[string]int{"a": 400, "z": 600} {
			priority := "normal"
			if name == "z" {
				priority = class
			}
			s.apply(fmt.Sprintf(`kind: Service
name: %s
spec:
  replicas: 2
  priorityClass: %s
  run: {exec: work}
  resources: {cpu: %d}
`, name, priority, cpu))
		}
		s.tick(time.Second)
		if got := s.pool("cloud").Status.Desired; got != want {
			t.Fatalf("class %s: got %d machines, want %d", class, got, want)
		}
	}
}
