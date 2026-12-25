package raft

import (
	"bytes"
	"os"
	"testing"
)

func TestDecodeCheckpoint(t *testing.T) {
	st, err := openStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	snap := snapshot{Index: 42, Term: 7, Peers: []string{"a", "b"}, Data: []byte("state")}
	if err := st.saveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(st.path("snapshot.json"))
	if err != nil {
		t.Fatal(err)
	}
	index, data, err := DecodeCheckpoint(raw)
	if err != nil || index != snap.Index || !bytes.Equal(data, snap.Data) {
		t.Fatalf("decoding checkpoint at index %d: %v", index, err)
	}
	for _, bad := range [][]byte{
		raw[:len(raw)-1],
		[]byte(`{"index":42,"term":7}`),
		[]byte(`{"index":0,"term":7,"data":"YQ=="}`),
		[]byte(`{"index":42,"data":"YQ=="}`),
		[]byte(`{"index":42,"term":7,"data":"!"}`),
	} {
		if _, _, err := DecodeCheckpoint(bad); err == nil {
			t.Error("accepted malformed checkpoint")
		}
	}
}
