package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestSnapshotDrill(t *testing.T) {
	key, src, archive, _ := snapshotFixture(t)
	runSnapshot(t, true, "save", "-key-file", key, "-in", src, "-out", archive)
	original := snapshotRead(t, archive)
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	args := []string{"drill", "-key-file", key, "-in", archive}
	runSnapshot(t, false, args...)
	args = append(args, "-isolated")
	runSnapshot(t, false, append(args, "-dir", scratch)...)
	runSnapshot(t, false, append(args, "-online")...)
	runSnapshot(t, false, append(args, "-o", "xml")...)
	runSnapshot(t, false, append(args, "-max-duration", "-1s")...)
	noClient := func() (*api.Client, error) { t.Fatal("offline operation tried to connect"); return nil, nil }
	var out bytes.Buffer
	if err := snapshotWithClient(t.Context(), &out, args, noClient); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "private-") || !strings.Contains(out.String(), "source Raft index 8; voters: 3; objects: 1; keys: 1; leases: 1") || !bytes.Equal(original, snapshotRead(t, archive)) {
		t.Fatal("bad drill report or modified input")
	}
	out.Reset()
	err := snapshotWithClient(t.Context(), &out, append(args, "-o", "json", "-max-duration", "1ns"), noClient)
	var report recoveryReport
	if err == nil || !strings.Contains(err.Error(), "exceeds -max-duration") || json.Unmarshal(out.Bytes(), &report) != nil || strings.Contains(out.String(), "private-") {
		t.Fatal("expected a slow drill report and a budget failure")
	}
	if report.SourceIndex != 8 || report.RecoveredIndex <= 8 || report.Voters != 3 ||
		report.Objects != 1 || report.Keys != 1 || report.Leases != 1 || report.SeedWritten || report.SecretsTested ||
		report.Backup != nil || report.Actions != (recoveryActions{}) || !slices.Contains(report.Excluded, "volumes") {
		t.Fatal("wrong drill scope")
	}
	p := report.Phases
	if !report.OverBudget || report.LimitSeconds != 1e-9 || p.Seed != 0 || p.Restore <= 0 || p.Election <= 0 ||
		p.Replicate <= 0 || report.IsolatedSeconds < p.Restore+p.Election+p.Replicate {
		t.Fatal("wrong drill timing")
	}
	out.Reset()
	err = snapshotWithClient(t.Context(), &out, append(args, "-o", "json", "-max-duration", "1h"), noClient)
	if err != nil || json.Unmarshal(out.Bytes(), &report) != nil || report.OverBudget || report.LimitSeconds != 3600 {
		t.Fatal("drill within budget failed")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := snapshotWithClient(ctx, io.Discard, args, noClient); !errors.Is(err, context.Canceled) {
		t.Fatal("ignored cancellation")
	}
	snapshotWrite(t, archive, original[:len(original)-1])
	out.Reset()
	if err := snapshotWithClient(t.Context(), &out, append(args, "-o", "json"), noClient); err == nil || out.Len() != 0 {
		t.Fatal("corrupt archive produced a report or succeeded")
	}
	if entries, err := os.ReadDir(scratch); err != nil || len(entries) != 0 {
		t.Fatal("left plaintext behind")
	}
}

// Take an actual checkpoint with a sealed Secret, then shut down the only
// source voter. No server or agent participates in the recovery.
func sealedCheckpoint(t *testing.T, token string) []byte {
	t.Helper()
	s, err := server.New(server.Config{ID: "original", Peers: []string{"original"}, Token: token, Dir: t.TempDir(), RaftHeartbeat: 15 * time.Millisecond, RaftElection: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := recoveryLeader(ctx, []*raft.Node{s.Raft()}); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(ctx, "POST", "/v1/apply", strings.NewReader("kind: Secret\nname: app\nspec:\n  data: {item: private-value}\n"))
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	if w.Code != 200 || s.Store().Get(spec.KindSecret, "app") == nil {
		t.Fatal("could not create sealed fixture")
	}
	raw, err := s.Raft().OnlineCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestSnapshotRecover(t *testing.T) {
	key, src, archive, _ := snapshotFixture(t)
	old, next := "private-original-token", strings.Repeat("ad", 32)
	snapshotWrite(t, src, sealedCheckpoint(t, old))
	if err := snapshotCmd(t.Context(), io.Discard, []string{"save", "-in", src, "-out", archive, "-key-file", key}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	dest := filepath.Join(dir, "seed")
	oldFile, newFile := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	snapshotWrite(t, oldFile, []byte(old+"\n"))
	snapshotWrite(t, newFile, []byte(next+"\n"))
	peers := []string{"10.0.0.1:4650", "10.0.0.2:4650", "10.0.0.3:4650", "10.0.0.4:4650", "10.0.0.5:4650"}
	args := []string{"recover", "-in", archive, "-key-file", key, "-dir", dest, "-old-token-file", oldFile, "-new-token-file", newFile}
	for _, p := range peers {
		args = append(args, "-peer", p)
	}
	runSnapshot(t, false, args...)
	args = append(args, "-isolated")
	snapshotWrite(t, oldFile, []byte("private-wrong"))
	runSnapshot(t, false, args...)
	snapshotWrite(t, oldFile, []byte(next))
	runSnapshot(t, false, args...)
	snapshotWrite(t, oldFile, []byte(old))
	if err := os.Chmod(newFile, 0644); err != nil {
		t.Fatal(err)
	}
	runSnapshot(t, false, args...)
	if err := os.Chmod(newFile, 0600); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{peers[0], "10.0.0.1:3333", "0.0.0.0:22", "127.0.0.1:21", "10.0.0.5:0", "not-a-voter"} {
		bad := slices.Clone(args)
		bad[len(bad)-2] = p
		runSnapshot(t, false, bad...)
	}
	runSnapshot(t, false, append(args[:len(args)-3:len(args)-3], "-isolated")...)
	if _, err := os.Lstat(dest); !os.IsNotExist(err) {
		t.Fatal("created seed on invalid input")
	}
	runSnapshot(t, false, append(args, "-max-duration", "1s")...)
	runSnapshot(t, false, append(args, "-o", "xml")...)
	var out bytes.Buffer
	if err := snapshotCmd(t.Context(), &out, args); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "Secrets resealed: 1") || !strings.Contains(out.String(), "voters: 5") || strings.Contains(out.String(), "private-") || strings.Contains(out.String(), next) {
		t.Fatal("invalid recovery report")
	}
	jsonDest := filepath.Join(t.TempDir(), "seed")
	out.Reset()
	if err := snapshotCmd(t.Context(), &out, append(args, "-dir", jsonDest, "-o", "json")); err != nil {
		t.Fatal(err)
	}
	var report recoveryReport
	if json.Unmarshal(out.Bytes(), &report) != nil || !report.SeedWritten || !report.SecretsTested ||
		report.Actions.SecretsResealed != 1 || report.Voters != 5 || report.Phases.Seed <= 0 ||
		strings.Contains(out.String(), "private-") || strings.Contains(out.String(), next) || strings.Contains(out.String(), peers[0]) {
		t.Fatal("wrong replacement report or leaked data")
	}
	if idx, _, err := raft.DecodeCheckpoint(snapshotRead(t, filepath.Join(jsonDest, "snapshot.json"))); err != nil || idx != report.RecoveredIndex {
		t.Fatal("reported index does not match seed")
	}
	runSnapshot(t, false, args...)
	entries, err := os.ReadDir(dest)
	if err != nil || len(entries) != 2 {
		t.Fatal("unexpected seed files")
	}
	for path, perm := range map[string]os.FileMode{dest: 0700, filepath.Join(dest, "snapshot.json"): 0600, filepath.Join(dest, "state.json"): 0600} {
		if st, err := os.Stat(path); err != nil || st.Mode().Perm() != perm {
			t.Fatal("unsafe seed permissions")
		}
	}
	raw := snapshotRead(t, filepath.Join(dest, "snapshot.json"))
	idx, data, err := raft.DecodeCheckpoint(raw)
	st := store.New()
	if err != nil || st.Restore(data) != nil || idx != st.Index() || bytes.Contains(raw, []byte("original")) || bytes.Contains(data, []byte("private-")) || bytes.Contains(data, []byte(next)) {
		t.Fatal("invalid seed or exposed plaintext")
	}
	if _, err := server.RecoveryBatch(st, old, next, false); err == nil {
		t.Fatal("old token still opens the Secret")
	}
	if b, err := server.RecoveryBatch(st, next, strings.Repeat("ab", 32), false); err != nil || len(b.Ops) != 1 {
		t.Fatal("new token cannot open the Secret")
	}
	exerciseSeed(t, dest, peers, idx)
}

func exerciseSeed(t *testing.T, dir string, peers []string, index uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	links := new(recoveryLinks)
	var nodes []*raft.Node
	for _, p := range peers {
		path := t.TempDir()
		for _, name := range []string{"snapshot.json", "state.json"} {
			snapshotWrite(t, filepath.Join(path, name), snapshotRead(t, filepath.Join(dir, name)))
		}
		st := store.New()
		n, err := raft.New(raft.Config{Dir: path, ID: p, Transport: links, FSM: st, Heartbeat: 20 * time.Millisecond, ElectionTimeout: 250 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close()
		if !slices.Equal(n.Peers(), peers) || st.Index() != index || st.Get(spec.KindSecret, "app") == nil {
			t.Fatal("voter did not load the seed")
		}
		nodes = append(nodes, n)
		links.nodes.Store(p, n)
	}
	leader, err := recoveryLeader(ctx, nodes)
	if err != nil {
		t.Fatal(err)
	}
	lost := 0
	for _, n := range nodes {
		if n == leader {
			continue
		}
		if err := n.Close(); err != nil {
			t.Fatal(err)
		}
		lost++
		if lost == 3 {
			break
		}
		if _, err := leader.Apply(ctx, store.Encode(&store.Batch{})); err != nil {
			t.Fatalf("lost quorum after %d failures: %v", lost, err)
		}
	}
	short, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	if _, err := leader.Apply(short, nil); err == nil {
		t.Fatal("minority committed a write")
	}
}
