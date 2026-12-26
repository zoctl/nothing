package ctrl

import (
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func reserveNode(s *sim, name string, cpu int) {
	s.t.Helper()
	v, _ := Load(s.st)
	n := v.Nodes[name]
	n.Status.RecoveryOnly, n.Status.CPU, n.Status.Memory = true, cpu, 1024
	s.write(store.Put(n.Object()))
}

func TestRecoveryReserve(t *testing.T) {
	s := newSim(t, "a", "b", "spare")
	reserveNode(s, "spare", 1000)
	s.apply(`kind: Service
name: web
spec:
  replicas: 2
  placement: {spread: node, prefer: {name: spare}}
  run: {exec: web}
  resources: {cpu: 500}
---
kind: Service
name: daemon
spec: {every: true, run: {exec: daemon}}
---
kind: Job
name: backup
spec: {placement: {nodes: {name: spare}}, run: {exec: save}}
`)
	s.tick(time.Second)
	s.tick(moveSettle)
	for _, owner := range []string{"Service/web", "Service/daemon"} {
		if got := nodesOf(s.instances(owner)); got != "a,b" {
			t.Fatalf("%s on %s", owner, got)
		}
	}
	if len(s.instances("Job/backup")) != 0 || !strings.Contains(s.job("backup").Status.Message, recoveryReserved) {
		t.Fatal("job used reserve")
	}
	v, _ := Load(s.st)
	if v.Capacity()[2].State != "recovery only" {
		t.Fatal(v.Capacity())
	}
	web := v.Services["web"]
	if f := v.ExplainPlacement(web.Ref(), &web.Spec.Template, false)[2]; f.Rejected != recoveryReserved || f.Hint == "" {
		t.Fatal(f)
	}
	v.Nodes["b"].Status.CPU, v.Nodes["b"].Status.Memory = 1000, 1024
	lost, spare := SimulateRecovery(v, []string{"a"})
	if len(lost) != 2 || lost[1].Name != "web" || len(lost[1].Placed) != 1 || lost[1].Placed[0] != "spare" || spare == nil || spare.CPU != 50 {
		t.Fatalf("loss %+v, ordinary spare %+v", lost, spare)
	}
	s.stuck["a"] = true
	s.tick(time.Minute)
	s.tick(time.Second)
	if got := nodesOf(s.instances("Service/web")); got != "b,spare" || s.service("web").Status.Recovering != 0 {
		t.Fatal(got)
	}
	if got := nodesOf(s.instances("Service/daemon")); got != "b" {
		t.Fatal(got)
	}
	if len(s.instances("Job/backup")) != 0 {
		t.Fatal("job used spare during recovery")
	}
}

func TestRecoveryDeficit(t *testing.T) {
	for _, change := range []string{"retry", "scale", "delete and recreate", "drain"} {
		t.Run(change, func(t *testing.T) {
			s := newSim(t, "a", "spare")
			reserveNode(s, "spare", 100)
			const web = `kind: Service
name: web
spec: {replicas: 2, resources: {cpu: 500}, run: {exec: web}}`
			s.apply(web)
			v, _ := Load(s.st)
			a := v.Nodes["a"]
			a.Status.CPU = 500
			s.write(store.Put(a.Object()))
			s.tick(time.Second)
			s.tick(time.Second)
			if got := nodesOf(s.instances("Service/web")); got != "a" {
				t.Fatal(got)
			}
			if change == "delete and recreate" {
				s.write(store.Delete(spec.KindService, "web"))
				s.apply(web)
			}
			if change == "drain" {
				a.Spec.Drain = true
				s.write(store.Put(a.Object()))
			} else {
				s.stuck["a"] = true
			}
			s.tick(time.Minute)
			want := 1
			if change == "delete and recreate" || change == "drain" {
				want = 0
			}
			if got := s.service("web").Status.Recovering; got != want {
				t.Fatalf("pending %d want %d", got, want)
			}
			if want == 1 {
				v, _ := Load(s.st)
				web := v.Services["web"]
				if st, _ := v.ObserveRollout(web); st.Recovering != 1 {
					t.Fatal("rollout lost pending recovery")
				}
				v.Nodes["spare"].Status.CPU = 2000
				if fit := v.ExplainPlacement(web.Ref(), &web.Spec.Template, false)[1]; fit.Rank != 1 {
					t.Fatal(fit)
				}
			}
			if change == "scale" {
				s.apply(strings.Replace(web, "replicas: 2", "replicas: 3", 1))
				want = 0
			}
			reserveNode(s, "spare", 2000)
			s.cache = Cache{}
			s.tick(time.Hour)
			s.tick(time.Second)
			if got := s.instances("Service/web"); len(got) != want || want == 1 && got[0].Spec.Node != "spare" || s.service("web").Status.Recovering != 0 {
				t.Fatalf("on %q, want %d on spare", nodesOf(got), want)
			}
		})
	}
}

func TestRecoveryDedicatedNode(t *testing.T) {
	s := newSim(t, "spare")
	reserveNode(s, "spare", 1000)
	s.apply(`kind: Service
name: db
spec: {stable: true, run: {exec: db}, rollout: {surge: 0, unavailable: 1}}`)
	s.tick(time.Second)
	v, _ := Load(s.st)
	if len(v.Instances) != 0 || v.takesBack("spare") {
		t.Fatal("accepted a stable ordinal")
	}
	v.Seen = s.seen
	j := &spec.Job{Spec: spec.JobSpec{Maintenance: &spec.Maintenance{Nodes: []string{"spare"}}}}
	if _, why := v.maintenanceHealth(j); !strings.Contains(why, recoveryReserved) {
		t.Fatal(why)
	}
}

func TestRecoveryOrdinaryFirst(t *testing.T) {
	s := newSim(t, "a", "b", "spare")
	reserveNode(s, "spare", 1000)
	s.apply(`kind: Service
name: web
spec: {placement: {prefer: {name: spare}}, run: {exec: web}}`)
	s.tick(time.Second)
	s.stuck["a"] = true
	s.tick(time.Minute)
	if got := nodesOf(s.instances("Service/web")); got != "b" {
		t.Fatal(got)
	}
	v, _ := Load(s.st)
	p := &spec.Pool{Spec: spec.PoolSpec{Labels: map[string]string{"name": "spare"}}}
	if !v.PoolHeld(p, "spare") || !v.PoolHeld(p, "") || v.PoolHeld(p, "b") {
		t.Fatal("pool can remove the reserve or can't remove a general node")
	}
}
