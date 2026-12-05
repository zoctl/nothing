package store

import (
	"bytes"
	"testing"
)

// Whatever is in the log, applying it doesn't panic, and a store restored
// from a snapshot is the store that made it: its next snapshot is the same
// bytes, and it applies what follows to the same end.
func FuzzApply(f *testing.F) {
	f.Add([]byte(`{"ops":[{"type":"put","object":{"kind":"Service","name":"a","spec":{"run":{"exec":"x"}}}}]}`),
		[]byte(`{"ops":[{"type":"status","kind":"Service","name":"a","status":{"x":1}},{"type":"delete","kind":"Service","name":"b"}]}`))
	f.Add([]byte(`{"kv":{"grant":{"id":7,"ttl":5}}}`),
		[]byte(`{"kv":{"txn":{"compare":[{"key":"L3g=","target":1}],"success":[{"put":{"key":"L3g=","value":"eQ==","lease":7}},{"range":{"key":"Lw==","end":"AA=="}}],"failure":[{"delete":{"key":"Lw==","end":"MA=="}},{"txn":{}}]}}}`))
	f.Add([]byte(`{"kv":{"revoke":[7]}}`), []byte(`{"atomic":true,"ops":[{"type":"put","if":0,"object":{"kind":"Job","name":"j"}},{"type":"delete","kind":"Job","name":"j","uid":3}]}`))
	f.Fuzz(func(t *testing.T, one, two []byte) {
		a := New()
		a.Apply(1, one)
		a.Apply(2, two)
		a.Apply(3, one)
		snap, err := a.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		b := New()
		if err := b.Restore(snap); err != nil {
			t.Fatalf("restoring its own snapshot: %v\n%s", err, snap)
		}
		again, err := b.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(snap, again) {
			t.Fatalf("a restored store snapshots differently:\n%s\n%s", snap, again)
		}
		a.Apply(4, two)
		b.Apply(4, two)
		sa, _ := a.Snapshot()
		sb, _ := b.Snapshot()
		if !bytes.Equal(sa, sb) {
			t.Fatalf("after one more batch the restored store differs:\n%s\n%s", sa, sb)
		}
	})
}
