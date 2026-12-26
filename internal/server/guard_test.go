package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestRolloutGuardLeaderChange(t *testing.T) {
	ss, _ := cluster(t, 3)
	s, _ := leader(t, ss)
	apply := func(secs string) *spec.Object {
		body := svcRun(secs) + "  rollout: {guard: {timeout: 1s, observe: 100ms}}\n"
		results(t, call(t, s, "POST", "/v1/apply", tok, body))
		return s.store.Get(spec.KindService, "s")
	}
	wait := func(done func(*spec.Service) bool) *spec.Service {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		for {
			o := s.store.Get(spec.KindService, "s")
			svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
			if err != nil {
				t.Fatal(err)
			}
			if done(svc) {
				return svc
			}
			if ctx.Err() != nil {
				t.Fatalf("generation %d, status %+v", svc.Generation, svc.Status)
			}
			s.store.Wait(ctx, o.Version, spec.KindService)
		}
	}
	// No nodes: neither the new nor the restored rollout can become ready.
	first := apply("60")
	second := apply("61")
	failing := wait(func(s *spec.Service) bool { return !s.Status.Guard.FailingSince.IsZero() })
	g := failing.Status.Guard
	if g.UID != first.UID || g.Generation != 2 || g.Deadline.IsZero() || g.Result != "" {
		t.Fatalf("not watching the update: %+v", g)
	}
	delete(ss, s.cfg.ID)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, _ = leader(t, ss)
	restored := wait(func(s *spec.Service) bool { return s.Generation == 3 && s.Status.Generation == 3 })
	g.Result = "rolledBack"
	if restored.Status.Guard != g || !bytes.Equal(s.store.Get(spec.KindService, "s").Spec, first.Spec) || !bytes.Equal(restored.History[0].Spec, second.Spec) {
		t.Fatalf("wrong rollback or lost progress: %+v", restored.Status)
	}
	v, errs := ctrl.Load(s.store)
	v.Now = g.Deadline.Add(time.Hour)
	if ops := guardOps(v, true); len(errs) != 0 || len(ops) != 0 {
		t.Fatalf("restored guard rearmed or wrote idle status: %v %+v", errs, ops)
	}
}

func watchedService() *spec.Service {
	s := &spec.Service{Meta: spec.Meta{Kind: spec.KindService, Name: "web", UID: 1, Generation: 3, Version: 8}}
	s.Spec.Run.Exec = "new"
	s.Spec.Rollout = &spec.Rollout{Guard: &spec.RolloutGuard{Timeout: spec.Duration(time.Minute), Observe: spec.Duration(10 * time.Second)}}
	s.Status = spec.ServiceStatus{Generation: 3, Replicas: 1, Updated: 1}
	s.Status.Guard = spec.GuardStatus{UID: 1, Generation: 3, Deadline: time.Unix(100, 0).UTC(), FailingSince: time.Unix(40, 0).UTC()}
	s.History = []spec.Revision{{Generation: 2, Spec: []byte(`{"run":{"exec":"previous"}}`)}, {Generation: 1, Spec: []byte(`{"run":{"exec":"oldest"}}`)}}
	return s
}

func TestGuardSamples(t *testing.T) {
	s := watchedService()
	sample := func(at int64, ready int, result string) {
		t.Helper()
		old := *s
		s.Status.Ready = ready
		if o := advanceGuard(&old, s, time.Unix(at, 0), true); o != nil || s.Status.Guard.Result != result {
			t.Fatalf("at %d: target %v guard %+v", at, o, s.Status.Guard)
		}
	}
	sample(50, 1, "")
	sample(59, 0, "")
	sample(60, 1, "")
	sample(69, 1, "")
	sample(70, 1, "ready")
	sample(110, 0, "ready") // a later outage isn't a rollout failure
	s = watchedService()
	sample(100, 1, "incomplete") // recovering at deadline
	sample(120, 0, "incomplete")
	s = watchedService()
	sample(93, 1, "")
	sample(95, 0, "")
	sample(100, 0, "incomplete") // too short a failure
}

func TestGuardRollbackChecks(t *testing.T) {
	for name, change := range map[string]func(*spec.Service){
		"uid":              func(s *spec.Service) { s.UID++ },
		"generation":       func(s *spec.Service) { s.Generation++ },
		"stale status":     func(s *spec.Service) { s.Status.Generation-- },
		"disabled":         func(s *spec.Service) { s.Spec.Rollout.Guard = nil },
		"missing progress": func(s *spec.Service) { s.Status.Guard = spec.GuardStatus{} },
		"first failure":    func(s *spec.Service) { s.Status.Guard.FailingSince = time.Time{} },
		"missing history":  func(s *spec.Service) { s.History = s.History[1:] },
		"unknown target":   func(s *spec.Service) { s.History[0].Spec = []byte(`{"newField":true,"run":{"exec":"x"}}`) },
		"read error":       func(*spec.Service) {},
	} {
		t.Run(name, func(t *testing.T) {
			old := watchedService()
			change(old)
			s := *old
			s.Status.Generation = s.Generation
			if o := advanceGuard(old, &s, time.Unix(100, 0), name != "read error"); o != nil {
				t.Fatal("unexpected rollback")
			}
		})
	}
}

func TestGuardRollbackCAS(t *testing.T) {
	st := store.New()
	put := func(i uint64, ops ...store.Op) error {
		return st.Apply(i, store.Encode(&store.Batch{Ops: ops})).(*store.Result).Err()
	}
	s := watchedService()
	s.Labels = map[string]string{"gitset": "prod"}
	s.GitCommit = "0123456789abcdef0123456789abcdef01234567"
	for i, raw := range [][]byte{s.History[1].Spec, s.History[0].Spec, s.SpecJSON()} {
		o := s.Object()
		o.Spec = raw
		if err := put(uint64(i+1), store.Put(o)); err != nil {
			t.Fatal(err)
		}
	}
	v, _ := ctrl.Load(st)
	v.Now = s.Status.Guard.Deadline
	ops := guardOps(v, true)
	if len(ops) != 1 || ops[0].UID != s.UID || ops[0].Object == nil || !bytes.Equal(ops[0].Object.Spec, s.History[0].Spec) {
		t.Fatalf("expected only the preceding spec: %+v", ops)
	}
	if !ops[0].Object.GitHold || ops[0].Object.GitCommit != "" {
		t.Fatal("guard rollback did not pause Git sync")
	}
	s.Status.Ready = 1
	if err := put(4, store.Status(s.Kind, s.Name, s.StatusJSON())); err != nil {
		t.Fatal(err)
	}
	if err := put(5, ops...); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("rollback raced recovery: %v", err)
	}
}

func TestGuardLateLeader(t *testing.T) {
	for _, tc := range []struct {
		ready bool
		since int64
		want  string
	}{
		{false, 91, "incomplete"}, {false, 90, "rolledBack"},
		{true, 91, "incomplete"}, {true, 90, "ready"},
	} {
		s := watchedService()
		s.Status.Guard.FailingSince = time.Unix(tc.since, 0)
		if tc.ready {
			s.Status.Ready = 1
			s.Status.Guard.ReadySince, s.Status.Guard.FailingSince = s.Status.Guard.FailingSince, time.Time{}
		}
		old := *s
		target := advanceGuard(&old, s, time.Unix(120, 0), true)
		if s.Status.Guard.Result != tc.want || (target != nil) != (tc.want == "rolledBack") {
			t.Errorf("ready=%t since=%d: got %+v, want %s", tc.ready, tc.since, s.Status.Guard, tc.want)
		}
	}
	for at, want := range map[int64]string{100: "ready", 101: "incomplete"} {
		s := watchedService()
		s.Spec.Rollout.Guard.Observe = 0
		old := *s
		s.Status.Ready = 1
		if advanceGuard(&old, s, time.Unix(at, 0), true) != nil || s.Status.Guard.Result != want {
			t.Errorf("first ready at %d: %+v", at, s.Status.Guard)
		}
	}
}

func guardWrite(st *store.Store, ops ...store.Op) error {
	if err := st.CheckRollouts(ops); err != nil {
		return err
	}
	return st.Apply(st.Index()+1, store.Encode(&store.Batch{Ops: ops})).(*store.Result).Err()
}

func guardFixture(t *testing.T, s *spec.Service, nodeReady, instanceReady bool) (*store.Store, *spec.Node, *spec.Instance) {
	t.Helper()
	st := store.New()
	for _, raw := range [][]byte{s.History[1].Spec, s.History[0].Spec, s.SpecJSON()} {
		o := s.Object()
		o.Spec = raw
		if err := guardWrite(st, store.Put(o)); err != nil {
			t.Fatal(err)
		}
	}
	n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "base"}, Status: spec.NodeStatus{Ready: nodeReady, Runtimes: []string{spec.RuntimeExec}}}
	in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Owner: s.Ref(), Name: "web-a"},
		Spec:   spec.InstanceSpec{Desired: spec.DesiredRun, Node: n.Name, Generation: s.Generation, Template: s.Spec.Template},
		Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: instanceReady, ReadySince: time.Unix(40, 0)}}
	if err := guardWrite(st, store.Put(n.Object()), store.Put(in.Object())); err != nil {
		t.Fatal(err)
	}
	return st, n, in
}

func guardPlan(t *testing.T, c *ctrl.Cache, st *store.Store, at int64) []store.Op {
	t.Helper()
	v, errs := c.Load(st)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	v.Now = time.Unix(at, 0).UTC()
	v.Seen = map[string]time.Time{"base": v.Now, "spot": v.Now}
	return guardOps(v, true)
}

func reconcile(t *testing.T, c *ctrl.Cache, st *store.Store, at int64) {
	t.Helper()
	v, errs := c.Load(st)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	v.Now = time.Unix(at, 0).UTC()
	v.Seen = map[string]time.Time{"base": v.Now, "spot": v.Now}
	if err := guardWrite(st, controllerOps(v)...); err != nil {
		t.Fatal(err)
	}
}

func TestGuardedRollbackChecksCurrentReadiness(t *testing.T) {
	// The Service status still says zero ready when the agent recovers.
	st, _, _ := guardFixture(t, watchedService(), true, true)
	s := &Server{store: st}
	r := httptest.NewRequest("POST", "/", nil)
	r.SetPathValue("kind", "Service")
	r.SetPathValue("name", "web")
	r.SetPathValue("uid", "1")
	r.SetPathValue("over", "3")
	w := httptest.NewRecorder()
	s.handleRollback(w, r)
	if w.Code != 409 || !bytes.Contains(w.Body.Bytes(), []byte("cannot confirm failure")) {
		t.Fatal(w.Code, w.Body)
	}
}

func TestGuardConflictDoesNotBlockPlacement(t *testing.T) {
	st, _, in := guardFixture(t, watchedService(), true, false)
	other := &spec.Service{Meta: spec.Meta{Kind: spec.KindService, Name: "other"}}
	other.Spec.Run.Exec = "other"
	if err := guardWrite(st, store.Put(other.Object())); err != nil {
		t.Fatal(err)
	}
	var c ctrl.Cache
	ops := guardPlan(t, &c, st, 100)
	in.Status.Ready = true
	if err := guardWrite(st, store.Status(in.Kind, in.Name, in.StatusJSON())); err != nil {
		t.Fatal(err)
	}
	if err := guardWrite(st, ops...); !errors.Is(err, store.ErrConflict) {
		t.Fatal(err)
	}
	reconcile(t, &c, st, 100)
	list, _ := st.List(spec.KindInstance, func(o *spec.Object) bool { return o.Owner == other.Ref() })
	if len(list) != 1 {
		t.Fatal("unrelated service not scheduled")
	}
}
func TestGuardRecoveryAfterPlanning(t *testing.T) {
	for _, kind := range []string{spec.KindInstance, spec.KindNode} {
		t.Run(kind, func(t *testing.T) {
			s := watchedService()
			st, n, in := guardFixture(t, s, kind != spec.KindNode, kind != spec.KindInstance)
			var c ctrl.Cache
			ops := guardPlan(t, &c, st, 100)
			if len(ops) != 1 || ops[0].Type != store.OpPut {
				t.Fatalf("expected rollback: %+v", ops)
			}
			// The agent writes only its object, not the Service version.
			in.Status.Ready, n.Status.Ready = true, true
			report := store.Status(in.Kind, in.Name, in.StatusJSON())
			if kind == spec.KindNode {
				report = store.Put(n.Object())
			}
			if err := guardWrite(st, report); err != nil {
				t.Fatal(err)
			}
			if err := guardWrite(st, ops...); !errors.Is(err, store.ErrConflict) {
				t.Fatalf("stale rollback: %v", err)
			}
			if err := guardWrite(st, guardPlan(t, &c, st, 101)...); err != nil {
				t.Fatal(err)
			}
			reconcile(t, &c, st, 101)
			v, _ := c.Load(st)
			if got := v.Services[s.Name]; got.Generation != 3 || got.Status.Guard.Result != "incomplete" || got.Status.Ready != 1 {
				t.Fatalf("recovery lost: %+v", got)
			}
		})
	}
}

func TestGuardPreferredMove(t *testing.T) {
	s := watchedService()
	s.Spec.Placement.Prefer = spec.Selector{"name": "spot"}
	st, n, _ := guardFixture(t, s, true, true)
	n.Name = "spot"
	if err := guardWrite(st, store.Put(n.Object())); err != nil {
		t.Fatal(err)
	}
	var c ctrl.Cache
	for _, at := range []int64{80, 85, 100} {
		if err := guardWrite(st, guardPlan(t, &c, st, at)...); err != nil {
			t.Fatal(err)
		}
		reconcile(t, &c, st, at)
		v, _ := c.Load(st)
		got := v.Services[s.Name]
		g := got.Status.Guard
		if got.Generation != 3 || got.Status.Moving == "" || !g.FailingSince.IsZero() {
			t.Fatalf("move counted as failure at %d: %+v", at, got.Status)
		}
		if at == 80 && g.ReadySince.Unix() != at || at == 100 && g.Result != "incomplete" {
			t.Fatalf("at %d: %+v", at, g)
		}
	}
}

func TestGuardWaitsForHeartbeat(t *testing.T) {
	s := watchedService()
	s.Status.Ready = 1
	s.Status.Guard.ReadySince = time.Unix(60, 0).UTC()
	s.Status.Guard.FailingSince = time.Time{}
	st, _, _ := guardFixture(t, s, true, true)
	for _, seen := range []int64{50, 79, 80} {
		v, _ := ctrl.Load(st)
		v.Now = time.Unix(80, 0)
		v.TTL = 10 * time.Second
		v.LeaderSince = time.Unix(79, 0)
		if seen == 50 {
			v.LeaderSince = time.Unix(40, 0)
		}
		v.Seen = map[string]time.Time{"base": time.Unix(seen, 0)}
		ops := guardOps(v, true)
		var status spec.ServiceStatus
		if len(ops) != 1 || json.Unmarshal(ops[0].Status, &status) != nil || (status.Guard.Result == "ready") != (seen == 80) || (seen < 80 && !status.Guard.ReadySince.IsZero()) {
			t.Fatalf("heartbeat %d: %+v", seen, status.Guard)
		}
	}
}

func TestGuardStatusOnlyCache(t *testing.T) {
	s := watchedService()
	s.Status.Ready = 1
	st, _, in := guardFixture(t, s, true, true)
	var c ctrl.Cache
	ops := guardPlan(t, &c, st, 70)
	if len(ops) != 1 || ops[0].Type != store.OpStatus || ops[0].IfRollout == nil {
		t.Fatalf("expected a conditional guard-only write: %+v", ops)
	}
	in.Status.Ready = false
	if err := guardWrite(st, store.Status(in.Kind, in.Name, in.StatusJSON())); err != nil {
		t.Fatal(err)
	}
	if err := guardWrite(st, ops...); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale readiness: %v", err)
	}
	v, _ := c.Load(st)
	if got := v.Services[s.Name].Status; got != s.Status {
		t.Fatalf("uncommitted status in cache: %+v", got)
	}
	before := st.Get(s.Kind, s.Name)
	reset := resetObservation(before, v.Services[s.Name])
	if reset == nil {
		t.Fatal("lost recovery did not break the failure interval")
	}
	if err := guardWrite(st, reset.Ops...); err != nil {
		t.Fatal(err)
	}
	if err := guardWrite(st, guardPlan(t, &c, st, 71)...); err != nil {
		t.Fatal(err)
	}
	reconcile(t, &c, st, 71)
	s.Status.Guard.FailingSince = time.Unix(71, 0).UTC()
	v, _ = c.Load(st)
	got := v.Services[s.Name]
	if got.Status.Ready != 0 || got.Status.Guard != s.Status.Guard || got.Generation != s.Generation || !bytes.Equal(st.Get(s.Kind, s.Name).Spec, before.Spec) {
		t.Fatalf("status-only update: %+v", got)
	}
}
