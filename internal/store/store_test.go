package store

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func obj(kind, name, specJSON string) *spec.Object {
	return &spec.Object{Meta: spec.Meta{Kind: kind, Name: name}, Spec: json.RawMessage(specJSON)}
}

func apply(t *testing.T, s *Store, idx uint64, b *Batch) *Result {
	t.Helper()
	if b.Time.IsZero() {
		b.Time = t0.Add(time.Duration(idx) * time.Second)
	}
	switch v := s.Apply(idx, Encode(b)).(type) {
	case *Result:
		return v
	case error:
		t.Fatalf("apply %d: %v", idx, v)
	}
	return nil
}

// A snapshot from v0.1.0 loads, and comes back out as it went in.
func TestSnapshotFromV010(t *testing.T) {
	data, err := os.ReadFile("testdata/v0.1.0.json")
	if err != nil {
		t.Fatal(err)
	}
	s := New()
	if err := s.Restore(data); err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{spec.KindService, spec.KindJob, spec.KindSchedule, spec.KindRoute, spec.KindConfig, spec.KindPool, spec.KindNode, spec.KindInstance} {
		if objs, _ := s.List(kind, nil); len(objs) != 1 {
			t.Errorf("%d of %s", len(objs), kind)
		}
	}
	out, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !sameJSON(data, out) {
		t.Fatalf("snapshot changed:\n%s", out)
	}
}

func TestPutGenerationHistory(t *testing.T) {
	s := New()
	r := apply(t, s, 1, &Batch{Ops: []Op{Put(obj(spec.KindService, "web", `{"replicas":1}`))}})
	if o := r.Objects[0]; o.Generation != 1 || o.Version != 1 || !o.Created.Equal(t0.Add(time.Second)) {
		t.Fatalf("first put %+v", o.Meta)
	}
	// Same spec, other spacing: no new generation.
	apply(t, s, 2, &Batch{Ops: []Op{Put(obj(spec.KindService, "web", `{ "replicas": 1 }`))}})
	if o := s.Get(spec.KindService, "web"); o.Generation != 1 || o.Version != 2 || len(o.History) != 0 {
		t.Fatalf("same spec %+v", o.Meta)
	}
	apply(t, s, 3, &Batch{Ops: []Op{Status(spec.KindService, "web", json.RawMessage(`{"ready":1}`))}})
	apply(t, s, 4, &Batch{Ops: []Op{Put(obj(spec.KindService, "web", `{"replicas":2}`))}})
	o := s.Get(spec.KindService, "web")
	if o.Generation != 2 || len(o.History) != 1 || string(o.History[0].Spec) != `{"replicas":1}` {
		t.Fatalf("new spec %+v %+v", o.Meta, o.History)
	}
	if string(o.Status) != `{"ready":1}` {
		t.Fatalf("put dropped the status: %s", o.Status)
	}
	for i := uint64(5); i < 20; i++ {
		apply(t, s, i, &Batch{Ops: []Op{Put(obj(spec.KindService, "web", `{"replicas":`+string(rune('0'+i%10))+`}`))}})
	}
	if o := s.Get(spec.KindService, "web"); len(o.History) != keepHistory {
		t.Fatalf("history %d", len(o.History))
	}
	// Instances keep no history.
	apply(t, s, 30, &Batch{Ops: []Op{Put(obj(spec.KindInstance, "web-1", `{"desired":"run"}`))}})
	apply(t, s, 31, &Batch{Ops: []Op{Put(obj(spec.KindInstance, "web-1", `{"desired":"stop"}`))}})
	if o := s.Get(spec.KindInstance, "web-1"); len(o.History) != 0 || o.Generation != 2 {
		t.Fatalf("instance %+v", o.Meta)
	}
}

func TestConditionalAndAtomic(t *testing.T) {
	s := New()
	apply(t, s, 1, &Batch{Ops: []Op{Put(obj(spec.KindConfig, "a", `{}`)).IfVersion(0)}})
	r := apply(t, s, 2, &Batch{Ops: []Op{Put(obj(spec.KindConfig, "a", `{"data":{"x":"1"}}`)).IfVersion(0), Put(obj(spec.KindConfig, "b", `{}`))}})
	if r.Errors[0] == "" || r.Objects[1] == nil || r.Err() == nil {
		t.Fatalf("non-atomic: %+v", r)
	}
	v := s.Apply(3, Encode(&Batch{Atomic: true, Ops: []Op{Put(obj(spec.KindConfig, "c", `{}`)), Delete(spec.KindConfig, "a").IfVersion(7)}}))
	if err, ok := v.(error); !ok || !errors.Is(err, ErrConflict) {
		t.Fatalf("atomic conflict: %v", v)
	}
	if s.Get(spec.KindConfig, "c") != nil {
		t.Fatal("failed atomic batch wrote")
	}
	apply(t, s, 4, &Batch{Atomic: true, Ops: []Op{Delete(spec.KindConfig, "a").IfVersion(1)}})
	if s.Get(spec.KindConfig, "a") != nil {
		t.Fatal("not deleted")
	}
	r = apply(t, s, 5, &Batch{Ops: []Op{Status(spec.KindInstance, "gone", nil)}})
	if r.Err() == nil {
		t.Fatal("status on a missing object")
	}
	// A status for an object of the same name made again is refused.
	apply(t, s, 6, &Batch{Ops: []Op{Put(obj(spec.KindInstance, "i", `{}`))}})
	apply(t, s, 7, &Batch{Ops: []Op{Delete(spec.KindInstance, "i")}})
	apply(t, s, 8, &Batch{Ops: []Op{Put(obj(spec.KindInstance, "i", `{}`))}})
	if uid := s.Get(spec.KindInstance, "i").UID; uid != 8 {
		t.Fatalf("uid %d", uid)
	}
	st := Status(spec.KindInstance, "i", json.RawMessage(`{}`))
	st.UID = 6
	if r := apply(t, s, 9, &Batch{Ops: []Op{st}}); !strings.Contains(r.Err().Error(), "replaced") {
		t.Fatalf("stale uid: %v", r.Err())
	}
}

func TestRolloutRead(t *testing.T) {
	s := New()
	svc := obj(spec.KindService, "web", `{}`)
	other := obj(spec.KindInstance, "other", `{}`)
	other.Owner = "Service/other"
	apply(t, s, 1, &Batch{Ops: []Op{Put(svc), Put(other)}})
	guard := Status(svc.Kind, svc.Name, json.RawMessage(`{"ready":0}`)).IfVersion(1)
	guard.IfRollout = &RolloutRead{}
	// An unrelated report doesn't change the observed set. A placement
	// in the same batch isn't part of the observation either.
	apply(t, s, 2, &Batch{Ops: []Op{Status(other.Kind, other.Name, json.RawMessage(`{"ready":true}`))}})
	in := obj(spec.KindInstance, "web-a", `{}`)
	in.Owner = svc.Ref()
	if err := apply(t, s, 3, &Batch{Ops: []Op{Put(in), guard}}).Err(); err != nil {
		t.Fatal(err)
	}
	// Now that the placement has committed, the same empty read set is
	// stale even with an up-to-date Service version.
	if err := s.CheckRollouts([]Op{guard}); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing pre-append conflict: %v", err)
	}
	with := Encode(&Batch{Ops: []Op{guard}})
	guard.IfRollout = nil
	if string(with) != string(Encode(&Batch{Ops: []Op{guard}})) {
		t.Fatal("leader check leaked into log")
	}
}

func TestWaitKinds(t *testing.T) {
	s := New()
	apply(t, s, 1, &Batch{Ops: []Op{Put(obj(spec.KindConfig, "a", `{}`))}})
	done := make(chan uint64)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done <- s.Wait(ctx, s.KindIndex(spec.KindInstance), spec.KindInstance)
	}()
	time.Sleep(20 * time.Millisecond)
	apply(t, s, 2, &Batch{Ops: []Op{Put(obj(spec.KindConfig, "b", `{}`))}})
	select {
	case <-done:
		t.Fatal("woke for another kind")
	case <-time.After(50 * time.Millisecond):
	}
	apply(t, s, 3, &Batch{Ops: []Op{Put(obj(spec.KindInstance, "x", `{}`))}})
	if got := <-done; got != 3 {
		t.Fatalf("woke at %d", got)
	}
}

func TestSnapshotRestore(t *testing.T) {
	s := New()
	apply(t, s, 1, &Batch{Ops: []Op{Put(obj(spec.KindService, "web", `{"replicas":1}`)), Put(obj(spec.KindNode, "n1", `{}`))}})
	apply(t, s, 2, &Batch{Ops: []Op{Put(obj(spec.KindService, "web", `{"replicas":3}`))}})
	data, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	r := New()
	if err := r.Restore(data); err != nil {
		t.Fatal(err)
	}
	o := r.Get(spec.KindService, "web")
	if o == nil || o.Generation != 2 || len(o.History) != 1 || r.Index() != 2 || r.KindIndex(spec.KindNode) != 1 {
		t.Fatalf("restored %+v index %d", o, r.Index())
	}
	list, idx := r.List(spec.KindNode, nil)
	if len(list) != 1 || idx != 1 {
		t.Fatalf("nodes %v %d", list, idx)
	}
}

// A Result carries its errors as text, and still says which kind they are.
func TestResultErrKeepsItsKind(t *testing.T) {
	s := New()
	res := s.Apply(1, Encode(&Batch{Ops: []Op{Delete(spec.KindService, "nope")}})).(*Result)
	if err := res.Err(); !errors.Is(err, ErrNotFound) || errors.Is(err, ErrConflict) {
		t.Fatalf("delete of nothing: %v", err)
	}
	o := obj(spec.KindService, "a", `{}`)
	s.Apply(2, Encode(&Batch{Ops: []Op{Put(o)}}))
	res = s.Apply(3, Encode(&Batch{Ops: []Op{Put(o).IfVersion(1)}})).(*Result)
	if err := res.Err(); !errors.Is(err, ErrConflict) || errors.Is(err, ErrNotFound) {
		t.Fatalf("stale write: %v", err)
	}
}

// A kind this binary doesn't know (a newer server's, while a cluster is
// being upgraded one server at a time) is kept through a snapshot like
// any other: a server that restarted from one mustn't differ from those
// that applied the log.
func TestSnapshotKeepsKindsItDoesNotKnow(t *testing.T) {
	a := New()
	a.Apply(1, Encode(&Batch{Ops: []Op{Put(obj("Volume", "data", `{"size":"1G"}`)), Put(obj(spec.KindService, "web", `{}`))}}))
	snap, err := a.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	b := New()
	if err := b.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if b.Get("Volume", "data") == nil {
		t.Fatalf("the snapshot lost Volume/data: %s", snap)
	}
	again, _ := b.Snapshot()
	if string(again) != string(snap) {
		t.Fatalf("restored and snapshotted again:\n%s\n%s", snap, again)
	}
}

// A batch that makes no sense is refused, op by op: the log is applied
// by every server, and one that panicked on an entry would on each start.
func TestBadOpsAreRefused(t *testing.T) {
	s := New()
	for i, b := range []string{
		`{"ops":[{"type":"put","kind":"Service","name":"a"}]}`,
		`{"ops":[{"type":"status","object":{"kind":"Service","name":"a"}}]}`,
		`{"ops":[{"type":"delete"}]}`,
		`{"ops":[{"type":"nope","kind":"Service","name":"a"}]}`,
		`{"kv":{}}`,
		`{"kv":{"txn":{"success":[{"put":{}}]}}}`,
	} {
		switch r := s.Apply(uint64(i+1), []byte(b)).(type) {
		case error:
		case *Result:
			if r.Err() == nil {
				t.Errorf("%s: applied", b)
			}
		default:
			t.Errorf("%s: %v", b, r)
		}
	}
}

// A list is the kind's objects by name, the ones Get returns, whatever
// order they were put and deleted in, and after a snapshot that has them
// in another.
func TestListStaysSorted(t *testing.T) {
	check := func(s *Store, want map[string]bool) {
		t.Helper()
		list, _ := s.List(spec.KindJob, nil)
		if list == nil || len(list) != len(want) {
			t.Fatalf("%d listed, want %d", len(list), len(want))
		}
		for i, o := range list {
			if !want[o.Name] || o != s.Get(spec.KindJob, o.Name) {
				t.Fatalf("listed %s, which isn't what Get has", o.Name)
			}
			if i > 0 && list[i-1].Name >= o.Name {
				t.Fatalf("%s listed before %s", list[i-1].Name, o.Name)
			}
		}
		some, _ := s.List(spec.KindJob, func(o *spec.Object) bool { return strings.HasSuffix(o.Name, "3") })
		for i, o := range some {
			if !strings.HasSuffix(o.Name, "3") || (i > 0 && some[i-1].Name >= o.Name) {
				t.Fatalf("filtered list: %s", o.Name)
			}
		}
	}
	s, want := New(), map[string]bool{}
	rng := rand.New(rand.NewPCG(1, 2))
	for idx := uint64(1); idx <= 2000; idx++ {
		name := "j" + strconv.Itoa(rng.IntN(60))
		switch k := rng.IntN(4); {
		case k == 0 && want[name]:
			apply(t, s, idx, &Batch{Ops: []Op{{Type: OpDelete, Kind: spec.KindJob, Name: name}}})
			delete(want, name)
		case k == 1 && want[name]:
			apply(t, s, idx, &Batch{Ops: []Op{{Type: OpStatus, Kind: spec.KindJob, Name: name, Status: json.RawMessage(`{"phase":"running"}`)}}})
		default:
			apply(t, s, idx, &Batch{Ops: []Op{Put(obj(spec.KindJob, name, `{"n":`+strconv.FormatUint(idx, 10)+`}`))}})
			want[name] = true
		}
		check(s, want)
	}
	if list, _ := s.List(spec.KindRoute, nil); list == nil || len(list) != 0 {
		t.Fatalf("a kind with nothing in it lists %v", list)
	}
	// A list is the caller's: changing it changes nobody else's.
	mine, _ := s.List(spec.KindJob, nil)
	clear(mine)
	check(s, want)

	var snap snapshot
	data, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &snap); err != nil {
		t.Fatal(err)
	}
	slices.Reverse(snap.Objects)
	if data, err = json.Marshal(snap); err != nil {
		t.Fatal(err)
	}
	r := New()
	if err := r.Restore(data); err != nil {
		t.Fatal(err)
	}
	check(r, want)
	again, err := r.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if first, _ := s.Snapshot(); string(first) != string(again) {
		t.Fatal("restored from another order, it snapshots differently")
	}
}
