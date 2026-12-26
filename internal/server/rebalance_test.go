package server

import (
	"errors"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestResourceMoveBeforeAppend(t *testing.T) {
	s := &Server{store: store.New()}
	now := time.Now().UTC()
	write := func(ops ...store.Op) {
		t.Helper()
		if err := guardWrite(s.store, ops...); err != nil {
			t.Fatal(err)
		}
	}
	node := func(name string, cpu int) store.Op {
		n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: name},
			Status: spec.NodeStatus{Ready: true, CPU: cpu, Runtimes: []string{"exec"}, Since: now.Add(-time.Hour)}}
		return store.Put(n.Object())
	}
	docs, err := spec.ParseYAML([]byte(`kind: Service
name: web
spec:
  run: {exec: web}
  placement: {strategy: balanced}
  resources: {cpu: 600}
  rebalance: {minGain: 10}
`))
	if err != nil {
		t.Fatal(err)
	}
	write(store.Put(docs[0]), node("a", 1000))
	plan := func() (*ctrl.View, []store.Op) {
		t.Helper()
		v, errs := ctrl.Load(s.store)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		v.Now, v.LeaderSince, v.Seen = now, now.Add(-time.Minute), map[string]time.Time{"a": now, "b": now}
		return v, controllerOps(v)
	}
	_, ops := plan()
	write(ops...)
	ins, _ := s.store.List(spec.KindInstance, nil)
	if len(ins) != 1 {
		t.Fatalf("got %d original instances", len(ins))
	}
	ready := []byte(`{"phase":"running","ready":true,"readySince":"1970-01-01T00:00:01Z"}`)
	write(store.Status(spec.KindInstance, ins[0].Name, ready), node("b", 2000))
	_, ops = plan()
	write(ops...) // committed ready counts
	move := func() (*ctrl.View, []store.Op) {
		t.Helper()
		v, ops := plan()
		if len(ops) != 2 || !v.Atomic || !v.CheckPlacementIndex || len(v.PlacementNodes) != 2 || s.checkPlacement(v) != nil {
			t.Fatalf("expected a checked pair of writes, got %d ops, nodes %v", len(ops), v.PlacementNodes)
		}
		return v, ops
	}
	v, _ := move()
	v.Seen["a"] = now.Add(-time.Minute)
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("accepted a stale source heartbeat")
	}
	v.Seen["a"] = now
	// Neither Node nor Service changed. The reservation used by the
	// controller can still be stale when a new instance appeared.
	other := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "other", Owner: "Job/other"},
		Spec: spec.InstanceSpec{Node: "b", Desired: spec.DesiredRun, Template: spec.Template{Resources: &spec.Resources{CPU: 1300}}}}
	write(store.Put(other.Object()))
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("accepted a surge after a competing reservation")
	}
	write(store.Delete(spec.KindInstance, "other"))
	v, ops = move()
	write(ops...)
	extra := v.Services["web"].Status.Moving
	write(store.Status(spec.KindInstance, extra, ready))
	v, _ = move()
	if v.Instances[ins[0].Name].Spec.Desired != spec.DesiredStop {
		t.Fatal("expected to retire original")
	}
	write(store.Status(spec.KindInstance, extra, []byte(`{"phase":"running","ready":false}`)))
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("accepted stop after surge lost readiness")
	}
}
