package server

import (
	"errors"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestPressureBeforeAppend(t *testing.T) {
	s := &Server{store: store.New()}
	n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "a"}, Status: spec.NodeStatus{Ready: true, Runtimes: []string{"exec"}, Pressure: map[string]string{"ioPressure": "clear"}}}
	docs, err := spec.ParseYAML([]byte(`{kind: Job, name: backup, spec: {run: {exec: save}, placement: {avoid: [ioPressure]}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := guardWrite(s.store, store.Put(n.Object()), store.Put(docs[0])); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	plan := func(beat time.Time) *ctrl.View {
		v, errs := ctrl.Load(s.store)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		v.Now, v.LeaderSince, v.Seen = now, now.Add(-time.Second), map[string]time.Time{"a": beat}
		controllerOps(v)
		return v
	}
	if v := plan(now.Add(-time.Second)); len(v.Instances) != 0 || len(v.PlacementNodes) != 0 {
		t.Fatal("used election seed")
	}
	v := plan(now)
	if len(v.Instances) != 1 || v.PlacementNodes["a"] == 0 || s.checkPlacement(v) != nil {
		t.Fatal("missing placement read set")
	}
	v.Seen["a"] = now.Add(-time.Minute)
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("used expired evidence")
	}
	v.Seen["a"] = now
	n.Status.Pressure["ioPressure"] = "high"
	if err := guardWrite(s.store, store.Put(n.Object())); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(s.checkPlacement(v), store.ErrConflict) || len(plan(now).Instances) != 0 {
		t.Fatal("accepted stale plan after pressure changed")
	}
}
