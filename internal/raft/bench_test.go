package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"testing"
)

var benchData = bytes.Repeat([]byte(`{"kind":"Instance","name":"web-1"}`), 9) // about a status write

// One write at a time through a cluster: what a lone client waits for.
func BenchmarkApply(b *testing.B) {
	for _, size := range []int{1, 3} {
		b.Run(fmt.Sprintf("nodes=%d", size), func(b *testing.B) {
			realDisk(b)
			c := newCluster(b, size, 0)
			n := c.node(c.leader())
			b.ReportAllocs()
			for b.Loop() {
				if _, err := n.Apply(context.Background(), benchData); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Writes from many clients at once: agents' statuses, heartbeats.
func BenchmarkApplyParallel(b *testing.B) {
	for _, size := range []int{1, 3} {
		b.Run(fmt.Sprintf("nodes=%d", size), func(b *testing.B) {
			realDisk(b)
			c := newCluster(b, size, 0)
			n := c.node(c.leader())
			b.ReportAllocs()
			b.SetParallelism(8)
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := n.Apply(context.Background(), benchData); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

// The same without the disk's sync: what Raft itself costs a write, with
// every call through JSON as on the wire.
func BenchmarkApplyNoDisk(b *testing.B) {
	for _, size := range []int{1, 3, 5} {
		b.Run(fmt.Sprintf("nodes=%d", size), func(b *testing.B) {
			c := newCluster(b, size, 4096)
			n := c.node(c.leader())
			forget.Store(true)
			b.Cleanup(func() { forget.Store(false) })
			b.ReportAllocs()
			b.SetParallelism(8)
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := n.Apply(context.Background(), benchData); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}

func benchEntries(n int) []Entry {
	out := make([]Entry, n)
	for i := range out {
		out[i] = Entry{Index: uint64(i + 1), Term: 3, Data: benchData}
	}
	return out
}

// The records of a batch, without the disk.
func BenchmarkEncodeEntries(b *testing.B) {
	entries := benchEntries(512)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := encodeEntries(entries); err != nil {
			b.Fatal(err)
		}
	}
}

// A server starting: a log of 4096 entries read back.
func BenchmarkLoadLog(b *testing.B) {
	realDisk(b)
	dir := b.TempDir()
	st, _ := openStorage(dir)
	if _, err := st.loadLog(); err != nil {
		b.Fatal(err)
	}
	if err := st.appendLog(benchEntries(4096)); err != nil {
		b.Fatal(err)
	}
	st.close()
	b.ReportAllocs()
	for b.Loop() {
		st, _ := openStorage(dir)
		got, err := st.loadLog()
		if err != nil || len(got) != 4096 {
			b.Fatal(len(got), err)
		}
		st.close()
	}
}

// What the HTTP transport does with a full batch on both ends.
func BenchmarkAppendCodec(b *testing.B) {
	req := &AppendRequest{Term: 3, Leader: "s1:4650", PrevIndex: 9, PrevTerm: 3, Entries: benchEntries(512), Commit: 9}
	b.ReportAllocs()
	for b.Loop() {
		body, err := json.Marshal(req)
		if err != nil {
			b.Fatal(err)
		}
		var got AppendRequest
		if err := json.Unmarshal(body, &got); err != nil || len(got.Entries) != 512 {
			b.Fatal(err)
		}
	}
}

// A heartbeat on both ends: every 150ms to every follower.
func BenchmarkHeartbeatCodec(b *testing.B) {
	req := &AppendRequest{Term: 3, Leader: "s1:4650", PrevIndex: 9, PrevTerm: 3, Commit: 9}
	b.ReportAllocs()
	for b.Loop() {
		body, _ := json.Marshal(req)
		var got AppendRequest
		if err := json.Unmarshal(body, &got); err != nil {
			b.Fatal(err)
		}
		out, _ := json.Marshal(&AppendResponse{Term: 3, Success: true, LastIndex: 9})
		var resp AppendResponse
		if err := json.Unmarshal(out, &resp); err != nil {
			b.Fatal(err)
		}
	}
}
