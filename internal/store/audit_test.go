package store

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
)

func TestAuditPageCheck(t *testing.T) {
	e := AuditRecord{Index: 2, Actor: "admin", Action: "create", Object: "Service/web", UID: 2, Generation: 1}
	later := e
	later.Index = 3
	p := AuditPage{Index: 3, UnavailableThrough: 1, Records: []AuditRecord{e, e, later}}
	if err := p.Check(3, &p.UnavailableThrough); err != nil {
		t.Fatal(err)
	}
	for _, since := range []uint64{0, 2, 3, 4} {
		if p.Check(3, &since) == nil {
			t.Errorf("accepted cursor %d", since)
		}
	}
	p.UnavailableThrough = 2 // A partial batch is visible without a cursor.
	if err := p.Check(3, nil); err != nil {
		t.Fatal(err)
	}
	for _, records := range [][]AuditRecord{nil, {later, e}, slices.Repeat([]AuditRecord{e}, keepAudit+1)} {
		p.Records = records
		if p.Check(3, nil) == nil {
			t.Errorf("accepted invalid page of %d records", len(records))
		}
	}
}

func TestAuditObjects(t *testing.T) {
	s := New()
	apply(t, s, 1, &Batch{})
	if s.Audit() != nil {
		t.Fatal("audit enabled by default")
	}
	create := Put(obj("Secret", "db", `{"data":{"value":"private"}}`))
	bad := Delete("Secret", "db").IfVersion(77)
	apply(t, s, 2, &Batch{Audit: "admin", Ops: []Op{create}})
	update := Status("Secret", "db", json.RawMessage(`{"message":"private"}`))
	if _, ok := s.Apply(3, Encode(&Batch{Audit: "admin", Atomic: true, Ops: []Op{update, bad}})).(error); !ok {
		t.Fatal("expected conflict")
	}
	apply(t, s, 4, &Batch{Audit: "controller", Ops: []Op{bad, update}})
	apply(t, s, 5, &Batch{Audit: "admin", Ops: []Op{Delete("Secret", "db")}})
	p := s.Audit()
	if p.UnavailableThrough != 1 || len(p.Records) != 3 || p.Index != 5 {
		t.Fatal(p)
	}
	for i, want := range []string{"create", "status", "delete"} {
		e := p.Records[i]
		if e.Action != want || e.UID != 2 || e.Generation != 1 || e.Object != "Secret/db" || e.Index != []uint64{2, 4, 5}[i] {
			t.Fatal(e)
		}
	}
	if data, err := json.Marshal(p); err != nil || bytes.Contains(data, []byte("private")) {
		t.Fatal("object payload in audit")
	}
	p.Records[0].Actor = "forged"
	if s.Audit().Records[0].Actor != "admin" {
		t.Fatal("caller changed audit history")
	}
	apply(t, s, 6, &Batch{Ops: []Op{create}})
	apply(t, s, 7, &Batch{Audit: "admin", Ops: []Op{update}})
	if s.Audit().UnavailableThrough != 6 {
		t.Fatal("gap hidden after disabled write")
	}
}

func TestAuditKV(t *testing.T) {
	s := New()
	batch := func(i uint64, op *KVOp) { s.Apply(i, Encode(&Batch{KV: op, Audit: "kv", Time: t0})) }
	grant := &KVOp{Grant: &Lease{ID: 1, TTL: 30}}
	batch(1, grant)
	batch(2, grant) // rejected
	batch(3, &KVOp{Txn: &Txn{Success: []Request{put("private-key", "private-data", 1), {Txn: &Txn{Success: []Request{put("x", "y", 1)}}}}}})
	batch(4, &KVOp{Txn: &Txn{Success: []Request{{Range: &Range{Key: []byte("x")}}}}})
	batch(5, &KVOp{Revoke: []int64{1}})
	batch(6, &KVOp{Revoke: []int64{1}})
	p := s.Audit()
	if len(p.Records) != 3 || p.Index != 6 {
		t.Fatal(p)
	}
	for i, want := range []string{"grant", "txn", "revoke"} {
		e := p.Records[i]
		if e.Action != want || e.Changes != int64(i+1) || e.Index != uint64(i*2+1) || e.Object != "KV/cluster" {
			t.Fatal(e)
		}
	}
	if data, err := json.Marshal(p); err != nil || bytes.Contains(data, []byte("private")) {
		t.Fatal("KV payload in audit")
	}
}

func TestAuditSnapshot(t *testing.T) {
	s := New()
	apply(t, s, 1, &Batch{Audit: "admin", Ops: []Op{Put(obj("Service", "web", `{}`))}})
	ops := make([]Op, keepAudit+1)
	for i := range ops {
		ops[i] = Status("Service", "web", nil)
	}
	apply(t, s, 3, &Batch{Audit: "controller", Ops: ops})
	apply(t, s, 4, &Batch{Audit: "promoter/release", ManualRollback: true, Ops: []Op{Put(obj("Service", "web", `{"replicas":3}`))}})
	p := s.Audit()
	if len(p.Records) != keepAudit || p.UnavailableThrough != 3 || p.Records[0].Index != 3 || p.Records[keepAudit-1].Action != "rollback" {
		t.Fatal("lost partial-batch watermark or ring order")
	}
	data, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	other := New()
	if err := other.Restore(data); err != nil {
		t.Fatal(err)
	}
	if again, err := other.Snapshot(); err != nil || !bytes.Equal(data, again) || !slices.Equal(p.Records, other.Audit().Records) {
		t.Fatal("audit changed across restore")
	}
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		t.Fatal(err)
	}
	snap.Audit.Records[0].Actor = "X-Nothing-By: forged"
	snap.Audit.Records[1].Object = "Config/invalid name"
	snap.Audit.Records[keepAudit-1].Action = "untrusted"
	data, err = json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Restore(data); err != nil {
		t.Fatal(err)
	}
	if got := other.Audit(); got.UnavailableThrough != 4 || len(got.Records) != keepAudit-3 {
		t.Fatal("invalid audit records not filtered or gap hidden")
	}
	if err := other.Restore([]byte(`{"index":8}`)); err != nil || other.Audit() != nil {
		t.Fatal("old snapshot retained audit from another history")
	}
}
