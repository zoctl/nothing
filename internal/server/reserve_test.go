package server

import (
	"errors"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestRecoveryBeforeAppend(t *testing.T) {
	s := &Server{store: store.New()}
	write := func(ops ...store.Op) {
		t.Helper()
		if err := guardWrite(s.store, ops...); err != nil {
			t.Fatal(err)
		}
	}
	node := func(name string) store.Op {
		return store.Put((&spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: name}, Status: spec.NodeStatus{Ready: true, Runtimes: []string{"exec"}, RecoveryOnly: name == "spare"}}).Object())
	}
	docs, err := spec.ParseYAML([]byte(`{kind: Service, name: web, spec: {run: {exec: web}}}`))
	if err != nil {
		t.Fatal(err)
	}
	write(node("a"), node("spare"), store.Put(docs[0]))
	now := time.Now()
	seed := now.Add(-time.Second)
	s.cfg.HeartbeatTTL = 30 * time.Second
	s.leaderTerm, s.leaderSince = 1, seed
	s.beats = map[string]time.Time{"spare": now}
	s.beatVersions = map[string]uint64{"spare": s.store.Get(spec.KindNode, "spare").Version}
	plan := func(a, spare time.Time) (*ctrl.View, []store.Op) {
		t.Helper()
		v, errs := ctrl.Load(s.store)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		v.LeaderTerm = s.leaderTerm
		v.Now, v.LeaderSince, v.Seen = now, seed, map[string]time.Time{"a": a, "spare": spare}
		ops := controllerOps(v)
		return v, ops
	}
	_, ops := plan(now, now)
	write(ops...)
	down := now.Add(-time.Minute)
	v, ops := plan(down, seed)
	if !v.Atomic || !v.CheckPlacementIndex || v.Services["web"].Status.Recovering != 1 || len(v.Instances) != 1 || len(v.PlacementNodes) != 0 {
		t.Fatal("used election seed or failed to guard the loss")
	}
	s.beats["a"] = now
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("late heartbeat did not cancel the loss")
	}
	s.beats["a"] = down
	if err := s.checkPlacement(v); err != nil {
		t.Fatal(err)
	}
	write(ops...)
	v, _ = plan(down, now)
	if !v.Atomic || !v.CheckPlacementIndex || v.PlacementNodes["spare"] == 0 || len(v.Instances) != 2 || v.Services["web"].Status.Recovering != 0 || s.checkPlacement(v) != nil {
		t.Fatal("expected a guarded replacement")
	}
	v.Seen["spare"] = down
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("accepted an expired heartbeat")
	}
	v.Seen["spare"] = now
	s.beatVersions["spare"]--
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("accepted a heartbeat for a previous reserve version")
	}
	s.beatVersions["spare"]++
	write(node("a"))
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("accepted a plan after the lost node returned")
	}
}
