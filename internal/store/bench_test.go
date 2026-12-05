package store

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

// benchStore is a small cluster's worth of state: nodes, services, their
// instances, and a KV space with kvKeys keys and a full event history.
func benchStore(b *testing.B, instances, kvKeys int) (*Store, uint64) {
	b.Helper()
	s := New()
	idx := uint64(0)
	put := func(batch *Batch) {
		idx++
		batch.Time = t0
		if err, ok := s.Apply(idx, Encode(batch)).(error); ok {
			b.Fatal(err)
		}
	}
	tmpl := `{"run":{"image":"registry.example.com/web:1.2.3","args":["-listen",":${port.http}"]},"ports":[{"name":"http"},{"name":"metrics","port":9100}],"env":{"DATABASE_URL":"${secret.web.databaseURL}","MODE":"production"},"ready":{"http":"/healthz","port":"http"},"resources":{"cpu":250,"memory":128}}`
	for i := range 10 {
		put(&Batch{Ops: []Op{Put(obj(spec.KindNode, fmt.Sprintf("node%d", i), `{}`))}})
	}
	for i := range instances / 3 {
		put(&Batch{Ops: []Op{Put(obj(spec.KindService, fmt.Sprintf("svc%d", i), `{"replicas":3,`+tmpl[1:]))}})
	}
	for i := range instances {
		o := obj(spec.KindInstance, fmt.Sprintf("svc%d-%05d", i/3, i), fmt.Sprintf(`{"node":"node%d","desired":"run","generation":1,"ports":{"http":%d,"metrics":9100},"template":%s}`, i%10, 20000+i, tmpl))
		o.Owner = fmt.Sprintf("Service/svc%d", i/3)
		o.Status = json.RawMessage(`{"phase":"running","ready":true}`)
		put(&Batch{Ops: []Op{Put(o)}})
	}
	for i := range kvKeys {
		put(&Batch{KV: &KVOp{Txn: &Txn{Success: []Request{{Put: &KVPut{Key: fmt.Appendf(nil, "/service/pg/members/%04d", i), Value: []byte(`{"state":"running","role":"replica"}`)}}}}}})
	}
	for i := range keepEvents {
		put(&Batch{KV: &KVOp{Txn: &Txn{Success: []Request{{Put: &KVPut{Key: fmt.Appendf(nil, "/service/pg/members/%04d", i%max(kvKeys, 1)), Value: []byte(`{"state":"running","role":"replica"}`)}}}}}})
	}
	return s, idx
}

// An instance's status report, the most common write there is.
func BenchmarkApplyStatus(b *testing.B) {
	s, idx := benchStore(b, 300, 0)
	data := Encode(&Batch{Time: t0, Ops: []Op{Status(spec.KindInstance, "svc7-00021", json.RawMessage(`{"phase":"running","ready":true,"cpu":12,"memory":34}`))}})
	b.ReportAllocs()
	for b.Loop() {
		idx++
		s.Apply(idx, data)
	}
}

// A controller's write of an object whose spec didn't change, as Typed
// marshals it: the same JSON as stored but for the order of its keys.
func BenchmarkApplyPutSameSpec(b *testing.B) {
	s, idx := benchStore(b, 300, 0)
	in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](s.Get(spec.KindInstance, "svc7-00021"))
	if err != nil {
		b.Fatal(err)
	}
	data := Encode(&Batch{Time: t0, Ops: []Op{Put(in.Object())}})
	b.ReportAllocs()
	for b.Loop() {
		idx++
		s.Apply(idx, data)
	}
}

// A put to the KV space with the event history full.
func BenchmarkKVPut(b *testing.B) {
	s, idx := benchStore(b, 0, 50)
	data := Encode(&Batch{Time: t0, KV: &KVOp{Txn: &Txn{Success: []Request{{Put: &KVPut{Key: []byte("/service/pg/leader"), Value: []byte("pg-0")}}}}}})
	b.ReportAllocs()
	for b.Loop() {
		idx++
		s.Apply(idx, data)
	}
}

// A watcher's look for what's new, with nothing new.
func BenchmarkEvents(b *testing.B) {
	s, idx := benchStore(b, 0, 50)
	r := &Range{Key: []byte("/service/pg/"), End: []byte("/service/pg0")}
	b.ReportAllocs()
	for b.Loop() {
		if ev, _, ok := s.Events(r, idx+1); !ok || len(ev) != 0 {
			b.Fatal(len(ev), ok)
		}
	}
}

// A prefix range that matches a few keys of many.
func BenchmarkRangePrefix(b *testing.B) {
	s, idx := benchStore(b, 0, 500)
	idx++
	s.Apply(idx, Encode(&Batch{Time: t0, KV: &KVOp{Txn: &Txn{Success: []Request{{Put: &KVPut{Key: []byte("/service/other/leader"), Value: []byte("x")}}}}}}))
	r := &Range{Key: []byte("/service/other/"), End: []byte("/service/other0")}
	b.ReportAllocs()
	for b.Loop() {
		if res, _ := s.Range(r); res.Count != 1 {
			b.Fatal(res.Count)
		}
	}
}

// Revoking a lease that holds one key of many.
func BenchmarkRevoke(b *testing.B) {
	s, idx := benchStore(b, 0, 500)
	grant := func(id int64) []byte { return Encode(&Batch{Time: t0, KV: &KVOp{Grant: &Lease{ID: id, TTL: 30}}}) }
	b.ReportAllocs()
	id := int64(0)
	for b.Loop() {
		id++
		b.StopTimer()
		idx++
		s.Apply(idx, grant(id))
		idx++
		s.Apply(idx, Encode(&Batch{Time: t0, KV: &KVOp{Txn: &Txn{Success: []Request{{Put: &KVPut{Key: []byte("/service/pg/leader"), Value: []byte("pg-0"), Lease: id}}}}}}))
		data := Encode(&Batch{Time: t0, KV: &KVOp{Revoke: []int64{id}}})
		b.StartTimer()
		idx++
		s.Apply(idx, data)
	}
}

func BenchmarkListInstances(b *testing.B) {
	s, _ := benchStore(b, 300, 0)
	b.ReportAllocs()
	for b.Loop() {
		if objs, _ := s.List(spec.KindInstance, nil); len(objs) != 300 {
			b.Fatal(len(objs))
		}
	}
}

func BenchmarkSnapshot(b *testing.B) {
	s, _ := benchStore(b, 300, 50)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := s.Snapshot(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRestore(b *testing.B) {
	s, _ := benchStore(b, 300, 50)
	data, err := s.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := New().Restore(data); err != nil {
			b.Fatal(err)
		}
	}
}

// The part of a snapshot that holds writes up.
func BenchmarkSnapshotLocked(b *testing.B) {
	s, _ := benchStore(b, 300, 50)
	b.ReportAllocs()
	for b.Loop() {
		s.gather()
	}
}
