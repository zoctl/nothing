package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func snapshotWrite(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func snapshotRead(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func snapshotFixture(t *testing.T) (key, src, archive string, state []byte) {
	t.Helper()
	dir := t.TempDir()
	key = filepath.Join(dir, "key")
	src = filepath.Join(dir, "snapshot.json")
	archive = filepath.Join(dir, "backup")
	k := make([]byte, 32)
	rand.Read(k)
	snapshotWrite(t, key, k)
	s := store.New()
	o := &spec.Object{Meta: spec.Meta{Kind: spec.KindSecret, Name: "app"}, Spec: json.RawMessage(`{"data":{"item":"private-value"}}`)}
	s.Apply(5, store.Encode(&store.Batch{Ops: []store.Op{store.Put(o)}}))
	s.Apply(6, store.Encode(&store.Batch{KV: &store.KVOp{Grant: &store.Lease{ID: 1, TTL: 60}}}))
	put := &store.KVPut{Key: []byte("item"), Value: []byte("private-value"), Lease: 1}
	s.Apply(7, store.Encode(&store.Batch{KV: &store.KVOp{Txn: &store.Txn{Success: []store.Request{{Put: put}}}}}))
	state, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	// The last entry was a no-op, so the store trails Raft by one.
	raw, err := json.Marshal(map[string]any{"index": 8, "term": 2, "peers": []string{"private-peer"}, "data": state})
	if err != nil {
		t.Fatal(err)
	}
	snapshotWrite(t, src, raw)
	return key, src, archive, state
}

func runSnapshot(t *testing.T, wantOK bool, args ...string) {
	t.Helper()
	var out bytes.Buffer
	err := dispatch(t.Context(), &out, "snapshot", args)
	if strings.Contains(out.String(), "private-") || (err != nil && strings.Contains(err.Error(), "private-")) {
		t.Fatal("leaked snapshot data")
	}
	if wantOK {
		if err != nil || !strings.Contains(out.String(), "index 8") {
			t.Fatalf("snapshot %s: missing success or checkpoint index: %v", args[0], err)
		}
	} else if err == nil || out.Len() != 0 {
		t.Fatalf("snapshot %s did not fail cleanly", args[0])
	}
}

func TestSnapshotOffline(t *testing.T) {
	key, src, archive, state := snapshotFixture(t)
	raw := snapshotRead(t, src)
	log := filepath.Join(filepath.Dir(src), "log")
	snapshotWrite(t, log, []byte("torn tail"))
	save := func(path string, ok bool) {
		runSnapshot(t, ok, "save", "-key-file", key, "-in", src, "-out", path)
	}
	save(archive, true)
	first := snapshotRead(t, archive)
	if bytes.Contains(first, []byte("private-")) || bytes.Contains(first, raw) || bytes.Contains(first, snapshotRead(t, key)) {
		t.Fatal("unencrypted backup")
	}
	save(archive, false)
	save(src, false)
	save(archive+"2", true)
	if !bytes.Equal(first, snapshotRead(t, archive)) || bytes.Equal(first, snapshotRead(t, archive+"2")) {
		t.Fatal("overwrote archive or reused nonce")
	}
	if !bytes.Equal(raw, snapshotRead(t, src)) || string(snapshotRead(t, log)) != "torn tail" {
		t.Fatal("changed source storage")
	}
	runSnapshot(t, true, "verify", "-key-file", key, "-in", archive)
	dir := filepath.Join(t.TempDir(), "isolated")
	args := []string{"restore", "-key-file", key, "-in", archive, "-dir", dir}
	runSnapshot(t, false, args...)
	args = append(args, "-isolated")
	// Even an empty directory isn't a fresh sandbox.
	runSnapshot(t, false, "restore", "-key-file", key, "-in", archive, "-dir", t.TempDir(), "-isolated")
	runSnapshot(t, true, args...)
	runSnapshot(t, false, args...)
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "store-export.json" {
		t.Fatalf("expected only an inert store export: %v", err)
	}
	export := filepath.Join(dir, entries[0].Name())
	for path, mode := range map[string]os.FileMode{archive: 0o600, dir: 0o700, export: 0o600} {
		if st, err := os.Stat(path); err != nil || st.Mode().Perm() != mode {
			t.Errorf("expected mode %o for %s", mode, filepath.Base(path))
		}
	}
	got := snapshotRead(t, export)
	s := store.New()
	if !bytes.Equal(got, state) || s.Restore(got) != nil || s.Get(spec.KindSecret, "app") == nil || s.Lease(1) == nil || s.Index() != 7 {
		t.Fatal("store state not preserved")
	}
}

func TestSnapshotAuthentication(t *testing.T) {
	key, src, archive, _ := snapshotFixture(t)
	runSnapshot(t, true, "save", "-key-file", key, "-in", src, "-out", archive)
	original := snapshotRead(t, archive)
	bad := archive + "-bad"
	reject := func(k string, b []byte) {
		t.Helper()
		snapshotWrite(t, bad, b)
		dir := filepath.Join(t.TempDir(), "restore")
		runSnapshot(t, false, "verify", "-key-file", k, "-in", bad)
		runSnapshot(t, false, "restore", "-key-file", k, "-in", bad, "-dir", dir, "-isolated")
		if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("wrote before authentication")
		}
	}
	wrong := snapshotRead(t, key)
	wrong[0] ^= 1
	snapshotWrite(t, key+"2", wrong)
	reject(key+"2", original)
	for _, i := range []int{0, len(snapshotHeader), len(original) / 2, len(original) - 1} {
		changed := bytes.Clone(original)
		changed[i] ^= 1
		reject(key, changed)
	}
	reject(key, original[:len(original)-1])
	reject(key, append(original, 0))
	reject(key, snapshotRead(t, src))

	// Authentication alone isn't enough: restore must check the store
	// before it creates a directory, even with the right key and tag.
	aead, err := snapshotCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	badStore := []byte(`{"index":8,"term":2,"data":"e30="}`) // {} is not a store snapshot
	reject(key, aead.Seal([]byte(snapshotHeader), nil, badStore, []byte(snapshotHeader)))
}

func TestSnapshotBadInputs(t *testing.T) {
	key, src, archive, _ := snapshotFixture(t)
	reject := func() {
		t.Helper()
		runSnapshot(t, false, "save", "-key-file", key, "-in", src, "-out", archive)
		if _, err := os.Lstat(archive); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("published invalid backup")
		}
	}
	k := snapshotRead(t, key)
	for _, data := range [][]byte{[]byte("password"), make([]byte, 32), append(k, '\n')} {
		snapshotWrite(t, key, data)
		reject()
	}
	snapshotWrite(t, key, k)
	if err := os.Chmod(key, 0o644); err != nil {
		t.Fatal(err)
	}
	reject()
	if err := os.Chmod(key, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, data := range []string{
		`private-value`, `{}`, `{"index":10,"kind_index":{},"objects":null}`,
		`{"index":1,"kind_index":{},"objects":[null]}`,
		`{"index":1,"kind_index":{},"objects":null,"kv":[null]}`,
		`{"index":1,"kind_index":{},"objects":null,"future":"private-value"}`,
	} {
		raw, err := json.Marshal(map[string]any{"index": 8, "term": 1, "data": []byte(data)})
		if err != nil {
			t.Fatal(err)
		}
		snapshotWrite(t, src, raw)
		reject()
	}
}
