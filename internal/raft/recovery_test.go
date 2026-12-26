package raft

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestRecoverySeed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new")
	data := []byte("state")
	for _, bad := range [][]string{nil, {"a", "b"}, {"a", "b", "b"}, {"a", "b", ""}, {"a", "b", "c", "d"}} {
		if CheckRecoverySeed(42, data, bad) == nil || WriteRecoverySeed(path, 42, data, bad) == nil {
			t.Fatal("accepted invalid membership")
		}
	}
	peers := []string{"a", "b", "c"}
	if WriteRecoverySeed(path, 0, data, peers) == nil || WriteRecoverySeed(path, ^uint64(0), data, peers) == nil || WriteRecoverySeed(path, 42, nil, peers) == nil {
		t.Fatal("accepted invalid input")
	}
	if err := CheckRecoverySeed(42, data, peers); err != nil {
		t.Fatal(err)
	}
	if err := WriteRecoverySeed(path, 42, data, peers); err != nil {
		t.Fatal(err)
	}
	if err := WriteRecoverySeed(path, 43, data, peers); err == nil {
		t.Fatal("overwrote existing seed")
	}
	st := &storage{dir: path}
	hs, err := st.loadHardState()
	if err != nil || hs.Term != 1 || hs.VotedFor != "" {
		t.Fatal("invalid starting hard state")
	}
	snap, err := st.loadSnapshot()
	if err != nil || snap.Term != hs.Term || snap.Index != 42 || !bytes.Equal(data, snap.Data) {
		t.Fatal("seed mismatch")
	}
}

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
