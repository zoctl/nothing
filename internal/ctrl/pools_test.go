package ctrl

import (
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestPoolMaintenance(t *testing.T) {
	for _, reboot := range []bool{false, true} {
		n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n"}, Status: spec.NodeStatus{Ready: !reboot}}
		j := &spec.Job{Spec: spec.JobSpec{Every: true}}
		j.Status.Maintenance = &spec.MaintenanceStatus{Target: n.Name, Stage: "update", Reboot: reboot}
		p := &spec.Pool{Meta: spec.Meta{Kind: spec.KindPool, Name: "pool"}, Spec: spec.PoolSpec{Max: 1}}
		v := &View{
			Now: time.Unix(100, 0), w: writer{at: map[string]int{}},
			Nodes: map[string]*spec.Node{n.Name: n}, Jobs: map[string]*spec.Job{"update": j}, Pools: map[string]*spec.Pool{p.Name: p},
		}
		p.Status = spec.PoolStatus{Desired: 1, Idle: map[string]time.Time{n.Name: v.Now.Add(-time.Hour)}}
		pools(v)
		if p.Status.Desired != 1 || len(p.Status.Removing) != 0 || v.Nodes["n"].Spec.Drain {
			t.Fatalf("reboot %t: %+v", reboot, p.Status)
		}
	}
}

func TestFailureDomainPool(t *testing.T) {
	s := newSim(t)
	s.node("old", map[string]string{"rack": "east"})
	s.apply(`kind: Pool
name: east
spec:
  labels: {pool: east, rack: east}
  max: 5
  aws: {region: us-east-1, group: east, secret: aws}
---
kind: Pool
name: west
spec:
  labels: {pool: west, rack: west}
  max: 5
  aws: {region: us-west-1, group: west, secret: aws}
---
kind: Service
name: web
spec:
  replicas: 4
  placement: {failureDomain: rack, spread: node}
  run: {exec: web}
`)
	check := func(east, west int) {
		t.Helper()
		a, b := s.pool("east").Status.Desired, s.pool("west").Status.Desired
		if a != east || b != west {
			t.Fatalf("desired east=%d west=%d, want %d and %d", a, b, east, west)
		}
	}
	s.tick(time.Second)
	check(0, 1) // east is occupied outside the Pool; west adds one rack
	s.node("west-1", map[string]string{"pool": "west", "rack": "west"})
	s.tick(3 * time.Minute)
	check(0, 1) // past cooldown, more nodes in either rack won't help
	s.drain("old", true)
	s.tick(time.Second)
	check(0, 1)
	s.tick(time.Second)
	check(1, 1) // the old instance stopped
}

func TestDrainUsesOnePoolForSpareDomain(t *testing.T) {
	s := newSim(t)
	s.node("a", map[string]string{"rack": "a"})
	s.node("b", map[string]string{"rack": "b"})
	s.apply(`kind: Pool
name: first
spec:
  labels: {pool: first, rack: spare}
  max: 2
  aws: {region: us-west-1, group: first, secret: aws}
---
kind: Pool
name: second
spec:
  labels: {pool: second, rack: spare}
  max: 2
  aws: {region: us-west-1, group: second, secret: aws}
---
kind: Service
name: web
spec:
  replicas: 2
  minAvailable: 2
  placement: {failureDomain: rack}
  run: {exec: web}
`)
	s.tick(time.Second)
	s.tick(time.Second)
	s.drain("a", true)
	for range 2 {
		s.tick(time.Second)
		if a, b := s.pool("first").Status.Desired, s.pool("second").Status.Desired; a != 1 || b != 0 {
			t.Fatalf("spare rack demand: %d %d", a, b)
		}
	}
}
func TestFailureDomainPoolNodeNames(t *testing.T) {
	s := newSim(t)
	s.apply(`kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 5
  aws: {region: us-east-1, group: cloud, secret: aws}
---
kind: Service
name: web
spec:
  replicas: 3
  placement: {failureDomain: name}
  run: {exec: web}
`)
	s.tick(time.Second)
	if got := s.pool("cloud").Status.Desired; got != 3 {
		t.Fatalf("desired %d, want one new node per replica", got)
	}
}
