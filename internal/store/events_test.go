package store

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestEventsTransitions(t *testing.T) {
	s := New()
	secret := obj(spec.KindSecret, "db", `{"data":{"key":"private-value"}}`)
	secret.Labels = map[string]string{"private-label": "private-value"}
	in := obj(spec.KindInstance, "web-1", `{"reason":"private-reason"}`)
	in.Owner = "Service/private-owner"
	apply(t, s, 1, &Batch{Ops: []Op{Put(secret), Put(in)}})
	// Preflight aborts the whole batch, even the valid delete.
	if _, ok := s.Apply(2, Encode(&Batch{Atomic: true, Ops: []Op{Delete(secret.Kind, secret.Name), Delete(spec.KindNode, "missing")}})).(error); !ok {
		t.Fatal("expected atomic failure")
	}
	st := func(raw string) Op { return Status(in.Kind, in.Name, json.RawMessage(raw)) }
	secret.Labels = nil
	apply(t, s, 3, &Batch{Ops: []Op{
		Put(secret), Delete(in.Kind, in.Name).IfVersion(99),
		st(`{"phase":"running","ready":true,"outputs":{"k":"private-output"}}`),
	}})
	apply(t, s, 4, &Batch{Ops: []Op{st(`{"phase":"running","ready":true,"message":"private-message"}`)}})
	apply(t, s, 5, &Batch{Ops: []Op{st(`{"phase":"running","ready":true,"restarts":1}`), st(`{"phase":"failed","message":"private-failure"}`)}})
	apply(t, s, 6, &Batch{Ops: []Op{st(`{"phase":"private-phase"}`), st(`{"phase":"created"}`), Delete(in.Kind, in.Name), Delete(secret.Kind, secret.Name)}})
	got, index := s.ClusterEvents()
	var types []string
	for _, e := range got {
		types = append(types, e.Type)
		if e.UID != 1 || e.Generation != 1 || !e.Time.Equal(t0.Add(time.Duration(e.Index)*time.Second)) {
			t.Fatalf("wrong metadata: %+v", e)
		}
	}
	want := []string{"created", "created", "running", "ready", "restarted", "failed", "notReady", "deleted", "deleted"}
	if index != 6 || !slices.Equal(types, want) || got[2].Index != 3 || got[7].Object != in.Ref() {
		t.Fatalf("index %d, events %+v", index, got)
	}
	// Both objects are gone. Only event history remains in the snapshot.
	data, err := s.Snapshot()
	if err != nil || bytes.Contains(data, []byte("private")) {
		t.Fatal("snapshot failed or retained object data in events")
	}
}

func TestEventsDecisions(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		s := New()
		var index uint64
		commit := func(ops ...Op) {
			index++
			if r := apply(t, s, index, &Batch{DecisionEvents: enabled, Ops: ops}); r.Errors != nil {
				t.Fatal(r.Errors)
			}
		}
		in := obj(spec.KindInstance, "web-1", `{"node":"worker","desired":"run"}`)
		job := obj(spec.KindJob, "update", `{}`)
		node := obj(spec.KindNode, "worker", `{}`)
		commit(Put(in), Put(job), Put(node))
		commit(Status(in.Kind, in.Name, json.RawMessage(`{"restarts":1,"restartCause":"liveness","message":"private"}`)))
		commit(Status(in.Kind, in.Name, json.RawMessage(`{"restarts":2,"restartCause":"private"}`)))
		node.Spec = json.RawMessage(`{"drain":true}`)
		in.Spec = json.RawMessage(`{"node":"worker","desired":"stop","reason":"node draining"}`)
		commit(Put(node), Put(in))
		stage := func(raw string) { commit(Status(job.Kind, job.Name, json.RawMessage(raw))) }
		stage(`{"maintenance":{"stage":"verify","target":"worker"}}`)
		stage(`{"maintenance":{"stage":"verify","target":"worker","instance":"step-1"}}`)
		stage(`{"maintenance":{"stage":"verify","target":"worker","instance":"step-1"},"message":"private"}`)
		stage(`{"maintenance":{"stage":"private","target":"worker","instance":"step-2"}}`)
		commit(Delete(in.Kind, in.Name), Delete(job.Kind, job.Name), Delete(node.Kind, node.Name))
		got, _ := s.ClusterEvents()
		var decisions []string
		for _, e := range got {
			if e.Decision != "" || e.Node != "" || e.Type == "maintenance" {
				decisions = append(decisions, e.Type+":"+e.Decision+":"+e.Node)
			}
		}
		var want []string
		if enabled {
			want = []string{"created:placed:worker", "restarted:liveness:worker", "spec:drain:", "spec:drain:worker", "maintenance:verify:worker"}
		}
		if !slices.Equal(decisions, want) {
			t.Fatal(enabled, decisions)
		}
		data, err := s.Snapshot()
		if err != nil || bytes.Contains(data, []byte("private")) {
			t.Fatal("snapshot failed or retained private status")
		}
		restored := New()
		if err := restored.Restore(data); err != nil {
			t.Fatal(err)
		}
		if after, _ := restored.ClusterEvents(); !slices.Equal(after, got) {
			t.Fatal("history changed on restore")
		}
	}
}

func TestEventsFilterDecisionOnRestore(t *testing.T) {
	s := New()
	if err := s.Restore([]byte(`{"index":5,"events":[
		{"object":"Instance/web-1","type":"restarted","decision":"private","node":"worker"},
		{"object":"Instance/web-1","type":"spec","decision":"move","node":"bad name"},
		{"object":"Job/patch","type":"maintenance","decision":"private","node":"worker"},
		{"object":"Secret/db","type":"created","decision":"placed","node":"worker"},
		{"object":"Raft/cluster","type":"leaderElected","term":1,"decision":"move","node":"worker"}
	]}`)); err != nil {
		t.Fatal(err)
	}
	got, _ := s.ClusterEvents()
	if len(got) != 4 {
		t.Fatal(got)
	}
	for _, e := range got {
		if e.Node != "" || e.Decision != "" {
			t.Fatal(e)
		}
	}
}

func TestEventsRollout(t *testing.T) {
	s := New()
	svc := obj(spec.KindService, "web", `{"replicas":1}`)
	apply(t, s, 1, &Batch{Ops: []Op{Put(svc)}})
	svc.Spec = json.RawMessage(`{"replicas":2}`)
	svc.Status = json.RawMessage(`{"guard":{"generation":2}}`)
	apply(t, s, 2, &Batch{Ops: []Op{Put(svc)}})
	apply(t, s, 3, &Batch{Ops: []Op{Status(svc.Kind, svc.Name, json.RawMessage(`{"guard":{"generation":2,"failingSince":"2026-03-01T12:00:00Z"}}`))}})
	svc.Spec = json.RawMessage(`{"replicas":1}`)
	svc.Status = json.RawMessage(`{"guard":{"generation":2,"result":"rolledBack"}}`)
	apply(t, s, 4, &Batch{Ops: []Op{Put(svc)}})
	apply(t, s, 5, &Batch{Ops: []Op{Status(svc.Kind, svc.Name, json.RawMessage(`{"generation":3,"ready":1,"guard":{"generation":2,"result":"private-result"}}`))}})
	got, _ := s.ClusterEvents()
	var types []string
	for _, e := range got {
		types = append(types, e.Type)
	}
	if !slices.Equal(types, []string{"created", "spec", "rolloutStarted", "spec", "rolledBack", "status"}) || got[4].Generation != 3 || got[4].Index != 4 {
		t.Fatalf("events %+v", got)
	}
}

func TestEventsManualRollback(t *testing.T) {
	s := New()
	o := obj(spec.KindRoute, "web", `{"service":"old"}`)
	apply(t, s, 1, &Batch{Ops: []Op{Put(o)}})
	o.Spec = json.RawMessage(`{"service":"new"}`)
	apply(t, s, 2, &Batch{Ops: []Op{Put(o)}})
	o.Spec = json.RawMessage(`{"service":"old"}`)
	apply(t, s, 3, &Batch{ManualRollback: true, Approver: "ops", Ops: []Op{Put(o)}})
	data, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := New()
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	got, _ := restored.ClusterEvents()
	if len(got) != 4 || got[2].Type != "spec" || got[3].Type != "manualRollback" || got[3].Generation != 3 || got[3].Index != got[2].Index ||
		got[2].Approver != "" || got[3].Approver != "ops" {
		t.Fatal(got)
	}
}

func TestEventsStatus(t *testing.T) {
	for _, tc := range []struct{ kind, before, after, want string }{
		{spec.KindNode, `{"ready":true}`, `{"ready":true,"version":"v2"}`, ""},
		{spec.KindNode, `{"ready":false}`, `{"ready":true}`, "ready"},
		{spec.KindNode, `{"pressure":{"cpuPressure":"clear"}}`, `{"pressure":{"cpuPressure":"high"}}`, "pressureChanged"},
		{spec.KindNode, `{"pressure":{"diskPressure":"high"}}`, `{"pressure":{"diskPressure":"high"},"version":"v2"}`, ""},
		{spec.KindRun, `{"phase":"running"}`, `{"phase":"cancelled"}`, "cancelled"},
		{spec.KindJob, `{"phase":"running"}`, `{"phase":"succeeded"}`, "succeeded"},
		{spec.KindService, `{"guard":{"generation":2}}`, `{"guard":{"generation":2,"result":"ready"}}`, "rolloutReady"},
		{spec.KindRoute, `{"phase":"timed","weight":25}`, `{"phase":"timed","weight":100}`, "canaryStep"},
		{spec.KindRoute, `{"phase":"verifying","weight":25}`, `{"phase":"verifying","weight":100}`, "canaryStep"},
		{spec.KindRoute, `{"phase":"verifying","weight":100}`, `{"phase":"promoted","weight":100}`, "canaryPromoted"},
		{spec.KindRoute, `{"phase":"verifying","weight":100}`, `{"phase":"rolledBack"}`, "canaryRolledBack"},
		{spec.KindPool, `{"desired":1}`, `{"desired":2}`, "status"},
		{spec.KindWorkflow, `{"runs":1}`, `{"runs":2}`, "status"},
		{spec.KindSchedule, `{}`, `{"last":"2026-03-01T12:00:00Z"}`, "status"},
	} {
		s := New()
		o := obj(tc.kind, "one", `{}`)
		o.Status = json.RawMessage(tc.before)
		apply(t, s, 1, &Batch{Ops: []Op{Put(o)}})
		apply(t, s, 2, &Batch{Ops: []Op{Status(o.Kind, o.Name, json.RawMessage(tc.after))}})
		got, _ := s.ClusterEvents()
		if tc.want == "" && len(got) == 1 {
			continue
		}
		if len(got) != 2 || got[1].Type != tc.want {
			t.Errorf("%s: want %q after creation, got %+v", tc.kind, tc.want, got)
		}
	}
}

func TestEventsApprover(t *testing.T) {
	s := New()
	o := obj(spec.KindRoute, "split", `{}`)
	o.Status = json.RawMessage(`{"awaiting":25}`)
	apply(t, s, 1, &Batch{Ops: []Op{Put(o)}, Approver: "ignored"})
	apply(t, s, 2, &Batch{Ops: []Op{Status(o.Kind, o.Name, json.RawMessage(`{"phase":"observing","weight":25}`))}, Approver: "release"})
	apply(t, s, 3, &Batch{Ops: []Op{Put(obj(spec.KindRun, "build-1", `{}`))}, Approver: "builder"})
	data, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := New()
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	got, _ := restored.ClusterEvents()
	if len(got) != 4 || got[0].Approver != "" || got[1].Type != "canaryApproved" || got[1].Approver != "release" || got[2].Approver != "" ||
		got[3].Type != "created" || got[3].Approver != "builder" {
		t.Fatal(got)
	}
}

func TestEventsRaftRestore(t *testing.T) {
	s := New()
	for i, typ := range []string{"leaderElected", "voterRemoved", "voterAdded", "private", "created"} {
		s.Apply(uint64(i+1), Encode(&Batch{Time: t0, Raft: &RaftEvent{Type: typ, Term: 42, MemberID: 9007199254740993}}))
	}
	before, index := s.ClusterEvents()
	if len(before) != 3 || index != 5 {
		t.Fatal(before, index)
	}
	data, err := s.Snapshot()
	if err != nil || !bytes.Contains(data, []byte(`"memberID":"9007199254740993"`)) {
		t.Fatal("lost member ID")
	}
	restored := New()
	if err := restored.Restore(data); err != nil {
		t.Fatal(err)
	}
	if got, idx := restored.ClusterEvents(); idx != index || !slices.Equal(got, before) {
		t.Fatal("changed history on restore")
	}
	if err := restored.Restore([]byte(`{"index":5,"events":[
		{"object":"Raft/cluster","type":"leaderElected","term":1,"approver":"bad","uid":1,"generation":1},
		{"object":"Raft/other","type":"voterAdded","term":1},
		{"object":"Node/a","type":"voterRemoved","term":1},
		{"object":"Node/b","type":"created","term":1,"memberID":"123"}
	]}`)); err != nil {
		t.Fatal(err)
	}
	got, _ := restored.ClusterEvents()
	if len(got) != 2 || got[0].Approver != "" || got[0].UID != 0 || got[0].Generation != 0 || got[1].Term != 0 || got[1].MemberID != 0 {
		t.Fatal("mixed Raft and object fields", got)
	}
}

func TestEventsRingReplay(t *testing.T) {
	a, b := New(), New()
	// Give the two rings different physical layouts by restoring just one.
	for i := uint64(1); i <= keepClusterEvents+17; i++ {
		op := Put(obj(spec.KindJob, "test", `{}`))
		if i%2 == 0 {
			op = Delete(spec.KindJob, "test")
		}
		batch := Encode(&Batch{Time: t0, Ops: []Op{op}})
		a.Apply(i, batch)
		b.Apply(i, batch)
		if i == keepClusterEvents+9 {
			data, err := b.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			b = New()
			if err := b.Restore(data); err != nil {
				t.Fatal(err)
			}
		}
	}
	list, idx := b.ClusterEvents()
	if len(list) != keepClusterEvents || idx != keepClusterEvents+17 {
		t.Fatal(len(list), idx)
	}
	for i, e := range list {
		if e.Index != uint64(i+18) {
			t.Fatalf("entry %d: %+v", i, e)
		}
	}
	clear(list)
	x, err := a.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	y, err := b.Snapshot()
	if err != nil || !bytes.Equal(x, y) {
		t.Fatal("replay and restore differ")
	}
	if err := b.Restore([]byte(`{"index":1,"objects":[]}`)); err != nil {
		t.Fatal(err)
	}
	if got, idx := b.ClusterEvents(); idx != 1 || got == nil || len(got) != 0 {
		t.Fatal("old snapshot retained history")
	}
}
