package ctrl

import (
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestPreviewGrowth(t *testing.T) {
	s := newSim(t, "one", "two")
	s.apply(`kind: Service
name: web
spec:
  placement: {spread: node}
  run: {exec: serve}
---
kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 6
  hourlyBudget: {machineMilliUSD: 30, limitMilliUSD: 65}
  aws: {region: us-east-1, group: workers, secret: aws}
`)
	s.tick(time.Second)
	v, errs := Load(s.st)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	v.Now = s.now
	check := func(baseline, projected, covered, waiting int) {
		t.Helper()
		r, err := v.PreviewGrowth("web", 5)
		if err != nil || r.Baseline["cloud"] != baseline || r.Projected["cloud"] != projected || r.Placed != 1 || r.Covered != covered || r.Waiting != waiting {
			t.Fatalf("preview %+v: %v", r, err)
		}
	}
	check(0, 2, 2, 1)
	p := v.Pools["cloud"]
	if p.Status.Desired != 0 || len(v.Instances) != 1 || v.Services["web"].Spec.ReplicaCount() != 1 {
		t.Fatal("preview modified inventory")
	}
	// Another workload already needs a machine even without growth.
	j := &spec.Job{Meta: spec.Meta{Kind: spec.KindJob, Name: "build"}}
	j.Spec.Run.Exec, j.Status.Message = "build", "no node fits"
	v.Jobs[j.Name] = j
	check(1, 2, 2, 1)
	delete(v.Jobs, j.Name)
	p.Status.Desired, p.Status.Changed = 1, v.Now
	check(1, 1, 1, 2) // cooldown, one machine booting
	p.Spec.Node.Runtimes = []string{spec.RuntimeContainerd}
	check(1, 1, 0, 3)
	if _, err := v.PreviewGrowth("web", 10000000); err == nil {
		t.Fatal("unbounded growth")
	}
}

func TestPreviewGrowthIdleIsolation(t *testing.T) {
	s := newSim(t)
	s.node("idle", map[string]string{"pool": "cloud"})
	s.apply(`kind: Service
name: web
spec:
  replicas: 0
  run: {exec: serve}
---
kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 2
  aws: {region: us-east-1, group: workers, secret: aws}
`)
	v, errs := Load(s.st)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	v.Now = s.now
	p := v.Pools["cloud"]
	p.Status.Desired = 1
	p.Status.Idle = map[string]time.Time{"idle": v.Now.Add(-time.Hour)}
	// Without growth the controller would drain the only node. That must
	// not hide it from the second simulation or change the input view.
	r, err := v.PreviewGrowth("web", 1)
	if err != nil || r.Placed != 1 || r.Projected["cloud"] != 1 || v.Nodes["idle"].Spec.Drain || len(p.Status.Idle) != 1 || len(p.Status.Removing) != 0 {
		t.Fatalf("preview %+v, Pool %+v: %v", r, p.Status, err)
	}
}

func TestPoolGrowth(t *testing.T) {
	s := newSim(t)
	const pool = `kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  min: 2
  max: 9
  maxGrowth: 1
  hourlyBudget: {machineMilliUSD: 30, limitMilliUSD: 125}
  aws: {region: us-east-1, group: workers, secret: aws}
`
	s.apply(pool + `---
kind: Service
name: batch
spec:
  replicas: 8
  placement: {spread: node}
  run: {exec: web}
`)
	check := func(after time.Duration, want int, msg string) {
		t.Helper()
		s.tick(after)
		st := s.pool("cloud").Status
		if st.Desired != want || !strings.Contains(st.Message, msg) || len(st.Removing) != 0 {
			t.Fatalf("want %d and %q, got %+v", want, msg, st)
		}
	}
	check(time.Second, 2, "") // the floor isn't rate limited
	check(time.Minute, 2, "cooldown")
	check(time.Minute, 3, "maxGrowth 1")
	check(2*time.Minute, 4, "hourly budget allows 4")
	check(2*time.Minute, 4, "hourly budget allows 4")
	s.apply(strings.Replace(pool, "125", "60", 1))
	check(2*time.Minute, 4, "hourly budget allows 2") // no forced shrink
	s.apply(strings.Replace(pool, "125", "200", 1))
	check(time.Second, 5, "maxGrowth 1")
}

func TestPoolsShareDemand(t *testing.T) {
	const pools = `kind: Pool
name: first
spec:
  labels: {pool: first}
  max: 5
  node: {cpu: 2000}
  maxGrowth: 1
  aws: {region: us-west-1, group: first, secret: aws}
---
kind: Pool
name: second
spec:
  labels: {pool: second}
  max: 5
  node: {cpu: 2000}
  aws: {region: us-west-1, group: second, secret: aws}
---
`
	const service = `kind: Service
name: web
spec:
  replicas: 3
  resources: {cpu: 1000}
  run: {exec: web}
`
	const job = `kind: Job
name: build
spec:
  resources: {cpu: 1000}
  run: {exec: build}
`
	for _, tt := range []struct {
		name, config, work string
		first, second      int
	}{
		{"job", pools, job, 1, 0},
		{"pack", pools, service + "---\n" + job, 1, 1},
		{"spread", pools, strings.Replace(service, "replicas:", "placement: {spread: node}\n  replicas:", 1), 1, 2},
		{"budget", strings.Replace(pools, "maxGrowth: 1", "hourlyBudget: {machineMilliUSD: 30, limitMilliUSD: 35}", 1), service, 1, 1},
		{"minimum", strings.Replace(pools, "name: second\nspec:", "name: second\nspec:\n  min: 1", 1), job, 0, 1},
		{"incompatible", strings.Replace(pools, "cpu: 2000", "cpu: 500", 1), job, 0, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newSim(t)
			s.apply(tt.config + tt.work)
			// Booting machines still cover demand after the cooldown.
			for _, d := range []time.Duration{time.Second, time.Second, 3 * time.Minute} {
				s.tick(d)
				a, b := s.pool("first").Status.Desired, s.pool("second").Status.Desired
				if a != tt.first || b != tt.second {
					t.Fatalf("after %s: desired %d and %d, want %d and %d", d, a, b, tt.first, tt.second)
				}
			}
		})
	}
}

func TestPoolBootClaimExpires(t *testing.T) {
	s := newSim(t)
	s.apply(`kind: Pool
name: first
spec:
  labels: {pool: first}
  max: 1
  boot: 5m
  aws: {region: us-west-1, group: first, secret: aws}
---
kind: Pool
name: second
spec:
  labels: {pool: second}
  max: 1
  aws: {region: us-west-1, group: second, secret: aws}
---
kind: Job
name: build
spec: {run: {exec: build}}
`)
	s.tick(time.Second)
	s.tick(4 * time.Minute)
	if s.pool("first").Status.Desired != 1 || s.pool("second").Status.Desired != 0 {
		t.Fatal("requested a second machine before boot timeout")
	}
	s.tick(time.Minute)
	if s.pool("second").Status.Desired != 1 {
		t.Fatal("failed boot kept the other Pool from growing")
	}
}

func TestPoolBudgetLeavesDomainForAnotherPool(t *testing.T) {
	s := newSim(t)
	s.apply(`kind: Pool
name: first
spec:
  labels: {pool: first, rack: west}
  max: 1
  hourlyBudget: {machineMilliUSD: 20, limitMilliUSD: 19}
  aws: {region: us-west-1, group: first, secret: aws}
---
kind: Pool
name: second
spec:
  labels: {pool: second, rack: west}
  max: 1
  aws: {region: us-west-1, group: second, secret: aws}
---
kind: Service
name: web
spec:
  placement: {failureDomain: rack}
  run: {exec: web}
`)
	s.tick(time.Second)
	if a, b := s.pool("first").Status.Desired, s.pool("second").Status.Desired; a != 0 || b != 1 {
		t.Fatalf("desired %d %d", a, b)
	}
}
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

func TestTopologyPools(t *testing.T) {
	for _, spread := range []string{"", "spread: node,"} {
		s := newSim(t)
		s.apply(`kind: Pool
name: first
spec:
  labels: {pool: first, rack: east}
  max: 5
  aws: {region: us-east-1, group: first, secret: aws}
---
kind: Pool
name: second
spec:
  labels: {pool: second, rack: east}
  max: 5
  aws: {region: us-east-1, group: second, secret: aws}
---
kind: Pool
name: third
spec:
  labels: {pool: third, rack: west}
  max: 5
  aws: {region: us-west-1, group: third, secret: aws}
---
kind: Service
name: web
spec:
  replicas: 3
  placement: {` + spread + ` topology: [{key: rack, values: [east, west], maxSkew: 2}]}
  run: {exec: web}
`)
		s.tick(time.Second)
		first := 1
		if spread != "" {
			first = 2
		}
		if a, b, c := s.pool("first").Status.Desired, s.pool("second").Status.Desired, s.pool("third").Status.Desired; a != first || b != 0 || c != 1 {
			t.Fatalf("%s: got %d %d %d", spread, a, b, c)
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

func TestFailureDomainsPool(t *testing.T) {
	s := newSim(t)
	s.node("old", map[string]string{"rack": "r1", "feed": "f1"})
	for _, p := range []struct{ name, rack, feed string }{
		{"a", "r2", "f1"}, // held by old
		{"b", "r2", "f2"}, // first claim
		{"c", "r3", "f2"}, // feed claimed by b
		{"d", "r2", "f3"}, // rack claimed by b
		{"e", "r3", "f3"}, // second claim
		{"f", "r4", "f4"}, // demand covered
	} {
		s.apply(`kind: Pool
name: ` + p.name + `
spec:
  labels: {pool: ` + p.name + `, rack: ` + p.rack + `, feed: ` + p.feed + `}
  max: 5
  aws: {region: us-west-1, group: ` + p.name + `, secret: aws}
`)
	}
	s.apply(`kind: Service
name: web
spec:
  replicas: 3
  placement: {failureDomains: [name, rack, feed]}
  run: {exec: web}
`)
	for range 2 {
		s.tick(time.Second)
		for name, want := range map[string]int{"a": 0, "b": 1, "c": 0, "d": 0, "e": 1, "f": 0} {
			if got := s.pool(name).Status.Desired; got != want {
				t.Fatalf("pool %s: got %d, want %d", name, got, want)
			}
		}
	}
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
