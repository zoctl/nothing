package store

import (
	"errors"
	"testing"
)

func kvApply(t *testing.T, s *Store, index uint64, op *KVOp) any {
	t.Helper()
	return s.Apply(index, Encode(&Batch{KV: op}))
}

func put(key, value string, lease int64) Request {
	return Request{Put: &KVPut{Key: []byte(key), Value: []byte(value), Lease: lease}}
}

// The calls Patroni makes: a lease, a member key on it, the leader key
// only when missing, an update only while it's ours, and the lease
// running out.
func TestKVLeaderElection(t *testing.T) {
	s := New()
	if l, ok := kvApply(t, s, 1, &KVOp{Grant: &Lease{ID: 7, TTL: 30}}).(*Lease); !ok || l.ID != 7 {
		t.Fatalf("grant: %v", l)
	}
	if err, _ := kvApply(t, s, 2, &KVOp{Grant: &Lease{ID: 7, TTL: 30}}).(error); err == nil {
		t.Fatal("granted lease 7 twice")
	}
	kvApply(t, s, 3, &KVOp{Txn: &Txn{Success: []Request{put("/service/pg/members/a", "{}", 7)}}})

	missing := Compare{Key: []byte("/service/pg/leader"), Target: TargetCreate, Number: 0}
	r := kvApply(t, s, 4, &KVOp{Txn: &Txn{Compare: []Compare{missing}, Success: []Request{put("/service/pg/leader", "a", 7)}}}).(*TxnResult)
	if !r.Succeeded {
		t.Fatal("a didn't get the leader key")
	}
	r = kvApply(t, s, 5, &KVOp{Txn: &Txn{Compare: []Compare{missing}, Success: []Request{put("/service/pg/leader", "b", 0)}}}).(*TxnResult)
	if r.Succeeded {
		t.Fatal("b took a held leader key")
	}
	ours := Compare{Key: []byte("/service/pg/leader"), Target: TargetValue, Value: []byte("a")}
	r = kvApply(t, s, 6, &KVOp{Txn: &Txn{Compare: []Compare{ours}, Success: []Request{put("/service/pg/leader", "a", 7)},
		Failure: []Request{{Txn: &Txn{Compare: []Compare{missing}, Success: []Request{put("/service/pg/leader", "a", 7)}}}}}}).(*TxnResult)
	if !r.Succeeded {
		t.Fatal("a couldn't update its own leader key")
	}

	if err, _ := kvApply(t, s, 7, &KVOp{Txn: &Txn{Success: []Request{put("/x", "y", 99)}}}).(error); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("put on lease 99: %v", err)
	}

	got, rev := s.Range(&Range{Key: []byte("/service/pg/"), End: []byte("/service/pg0")})
	if got.Count != 2 || rev != 7 {
		t.Fatalf("range: %d keys at %d", got.Count, rev)
	}
	if kv := got.KVs[0]; string(kv.Key) != "/service/pg/leader" || kv.Version != 2 || kv.Create != 4 || kv.Mod != 6 {
		t.Fatalf("leader key: %+v", kv)
	}

	// Snapshots carry keys and leases.
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	s2 := New()
	if err := s2.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if got, _ := s2.Range(&Range{Key: []byte("/"), End: []byte{0}}); got.Count != 2 || s2.Lease(7) == nil {
		t.Fatalf("restored %d keys, lease %v", got.Count, s2.Lease(7))
	}
	if _, _, ok := s2.Events(&Range{Key: []byte("/"), End: []byte{0}}, 3); ok {
		t.Fatal("a restored store has events from before its snapshot")
	}

	kvApply(t, s, 8, &KVOp{Revoke: []int64{7}})
	if got, _ := s.Range(&Range{Key: []byte("/"), End: []byte{0}}); got.Count != 0 {
		t.Fatalf("keys outlived their lease: %+v", got.KVs)
	}
	evs, _, ok := s.Events(&Range{Key: []byte("/service/pg/leader")}, 5)
	if !ok || len(evs) != 2 || evs[0].Delete || !evs[1].Delete || evs[1].KV.Mod != 8 {
		t.Fatalf("events: %v %+v", ok, evs)
	}
}

func TestKVDeleteRange(t *testing.T) {
	s := New()
	kvApply(t, s, 1, &KVOp{Txn: &Txn{Success: []Request{put("a", "1", 0), put("b", "2", 0), put("c", "3", 0)}}})
	r := kvApply(t, s, 2, &KVOp{Txn: &Txn{Success: []Request{{Delete: &Range{Key: []byte("a"), End: []byte("c")}}}}}).(*TxnResult)
	if n := *r.Responses[0].Deleted; n != 2 {
		t.Fatalf("deleted %d", n)
	}
	got, _ := s.Range(&Range{Key: []byte("a"), End: []byte{0}, Limit: 5})
	if got.Count != 1 || string(got.KVs[0].Key) != "c" {
		t.Fatalf("left: %+v", got.KVs)
	}
	stale := Compare{Key: []byte("c"), Target: TargetMod, Number: 9}
	if r := kvApply(t, s, 3, &KVOp{Txn: &Txn{Compare: []Compare{stale}, Success: []Request{put("c", "4", 0)}}}).(*TxnResult); r.Succeeded {
		t.Fatal("put past a stale mod revision")
	}
}
