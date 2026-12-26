package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestSnapshotCredential(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backup.token")
	args := []string{"credential", "-out", path}
	var out bytes.Buffer
	if err := dispatch(t.Context(), &out, "snapshot", args); err != nil {
		t.Fatal(err)
	}
	token := snapshotRead(t, path)
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0600 || !server.ValidBackupToken(string(token)) || out.String() != fmt.Sprintf("backupTokenSHA256: \"%x\"\n", sha256.Sum256(token)) {
		t.Fatal("expected private token file and only the digest on stdout")
	}
	out.Reset()
	if err := dispatch(t.Context(), &out, "snapshot", args); err == nil || out.Len() != 0 || !bytes.Equal(snapshotRead(t, path), token) {
		t.Fatal("overwrote a credential")
	}
	t.Setenv("NOTHING_ADDR", "")
	t.Setenv("NOTHING_CACERT", "")
	t.Setenv("NOTHING_CONFIG", write(t, "agent.yaml", "token: private-admin\nservers: [a:1]\nadvertise: a:1\n"))
	t.Setenv("NOTHING_TOKEN", "private-admin")
	if _, err := backupClient(string(token)); err == nil {
		t.Fatal("used discovered addresses")
	}
	t.Setenv("NOTHING_ADDR", "https://one,https://two")
	c, err := backupClient(string(token))
	if err != nil || c.Token != string(token) || strings.Join(c.Addrs, ",") != "https://one,https://two" {
		t.Fatal("expected explicit target and scoped credential")
	}
}

func TestSnapshotCredentialTTL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backup.token")
	args := []string{"credential", "-out", path, "-ttl"}
	var out bytes.Buffer
	for _, ttl := range []string{"0s", "59s", "721h", "bad"} {
		if dispatch(t.Context(), &out, "snapshot", append(args, ttl)) == nil || out.Len() != 0 {
			t.Fatal("accepted", ttl)
		}
	}
	before := time.Now().Add(time.Hour).Truncate(time.Second)
	if err := dispatch(t.Context(), &out, "snapshot", append(args, "1h")); err != nil {
		t.Fatal(err)
	}
	token := snapshotRead(t, path)
	f := strings.Fields(out.String())
	if !server.ValidBackupToken(string(token)) || len(f) != 2 || f[0] != fmt.Sprintf("%x", sha256.Sum256(token)) {
		t.Fatal("expected digest and expiry only")
	}
	exp, err := time.Parse(time.RFC3339, f[1])
	if err != nil || exp.Before(before) || exp.After(time.Now().Add(time.Hour)) {
		t.Fatal("wrong expiry")
	}
	file := write(t, "backup.keys", out.String())
	if err := server.ValidateBackup("admin", "", file, true); err != nil {
		t.Fatal(err)
	}
}
func TestBackupStatus(t *testing.T) {
	key, src, _, _ := snapshotFixture(t)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	status := func(extra ...string) error {
		out.Reset()
		return snapshotWithClient(t.Context(), &out, append([]string{"status", "-key-file", key, "-dir", dir}, extra...), func() (*api.Client, error) { t.Fatal("contacted cluster"); return nil, nil })
	}
	if status() == nil {
		t.Fatal("empty directory accepted")
	}
	archive := filepath.Join(dir, "nothing-auto-00000000000000000008-20000101T000000Z.enc")
	runSnapshot(t, true, "save", "-in", src, "-key-file", key, "-out", archive)
	if err := status(); err != nil || !strings.Contains(out.String(), "latest Raft index 8") {
		t.Fatalf("could not read backup history: %v", err)
	}
	if status("-require-authenticated-time") == nil || out.Len() != 0 {
		t.Fatal("strict check trusted a v1 filename")
	}
	var report struct {
		Count, Index int
		Stale        bool
		AgeSeconds   float64
	}
	if err := status("-o", "json", "-max-age", "1h"); err == nil || json.Unmarshal(out.Bytes(), &report) != nil || report.Index != 8 || report.Count != 1 || !report.Stale || report.AgeSeconds <= 3600 || strings.Contains(out.String(), "private-") {
		t.Fatal("expected a stale backup report and an error")
	}
	future := strings.Replace(archive, "-20000101T", "-99990101T", 1)
	if err := os.Rename(archive, future); err != nil {
		t.Fatal(err)
	}
	if status() == nil {
		t.Fatal("future timestamp accepted")
	}
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := lockBackups(dir); err == nil {
		t.Fatal("public directory accepted")
	}
}

func TestBackupAuthenticatedTime(t *testing.T) {
	key, src, offsite, _ := snapshotFixture(t)
	aead, err := snapshotCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const stamp = "20000101T000000Z"
	raw := snapshotRead(t, src)
	enc := sealArchive(aead, raw, stamp)
	archive := filepath.Join(dir, "nothing-auto-00000000000000000008-"+stamp+".enc")
	snapshotWrite(t, archive, enc)
	var out bytes.Buffer
	status := func() error {
		out.Reset()
		return backupStatus(t.Context(), &out, []string{"-key-file", key, "-dir", dir, "-max-age", "1h", "-require-authenticated-time", "-o", "json"})
	}
	var report struct{ Stale, TimeAuthenticated bool }
	if status() == nil || json.Unmarshal(out.Bytes(), &report) != nil || !report.Stale || !report.TimeAuthenticated {
		t.Fatal("missing authenticated stale report")
	}
	// A new filename cannot make an old backup fresh, but individual
	// archives still verify after copying to an unrelated offsite path.
	fresh := time.Now().UTC().Format(backupTime)
	renamed := strings.Replace(archive, stamp, fresh, 1)
	if err := os.Rename(archive, renamed); err != nil {
		t.Fatal(err)
	}
	if status() == nil || out.Len() != 0 {
		t.Fatal("accepted renamed point")
	}
	runSnapshot(t, true, "verify", "-key-file", key, "-in", renamed)
	runSnapshot(t, true, "restore", "-key-file", key, "-in", renamed, "-isolated", "-dir", filepath.Join(t.TempDir(), "export"))
	for _, invalid := range [][]byte{
		bytes.Replace(enc, []byte(stamp), []byte(fresh), 1),
		append([]byte(snapshotHeader), enc[len(timedSnapshotHeader)+len(stamp):]...),
		enc[:len(timedSnapshotHeader)+1],
		enc[:len(enc)-1],
		sealArchive(aead, raw, "20001301T000000Z"),
	} {
		snapshotWrite(t, offsite, invalid)
		runSnapshot(t, false, "verify", "-key-file", key, "-in", offsite)
	}
}

func TestBackupLoop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		calls := 0
		err := backupLoop(ctx, time.Hour, func() error {
			if time.Since(start) != time.Duration(calls)*65*time.Minute {
				t.Fatal("wrong schedule")
			}
			calls++
			if calls == 3 {
				cancel()
			}
			time.Sleep(5 * time.Minute)
			return nil
		})
		if err != nil || calls != 3 || time.Since(start) != 135*time.Minute {
			t.Fatal("did not stop when canceled")
		}
		if err := backupLoop(t.Context(), time.Hour, func() error { return io.ErrUnexpectedEOF }); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal("failed backup not reported")
		}
	})
}

func TestSnapshotBackup(t *testing.T) {
	key, _, _, state := snapshotFixture(t)
	token := server.BackupPrefix + strings.Repeat("ab", 32)
	file := write(t, "credential", token)
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	manual := filepath.Join(dir, "manual.enc")
	snapshotWrite(t, manual, []byte("keep"))
	args := []string{"-online", "-token-file", file, "-key-file", key, "-dir", dir, "-keep", "2", "-drill"}
	var index uint64
	var calls int
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Header.Get("Authorization") != "Bearer "+token || r.Method != "POST" || r.URL.RequestURI() != "/v1/snapshot" {
			t.Fatal("wrong backup request")
		}
		if index == 0 {
			http.Error(w, "private-error", 503)
			return
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"index": index, "term": 2, "data": state}); err != nil {
			t.Fatal(err)
		}
	})
	client := func(credential string) (*api.Client, error) {
		return &api.Client{Token: credential, Addrs: []string{"https://one"}, HTTP: &http.Client{Transport: handlerTransport{h}}}, nil
	}
	run := func(n uint64, ok bool) string {
		t.Helper()
		index = n
		var report bytes.Buffer
		err := scheduledBackup(t.Context(), &report, args, client)
		if strings.Contains(report.String(), token) || strings.Contains(report.String(), "private-") || (err != nil && (strings.Contains(err.Error(), token) || strings.Contains(err.Error(), "private-"))) {
			t.Fatal("backup leaked data")
		}
		if ok && (err != nil || !strings.Contains(report.String(), "drill passed") || !strings.Contains(report.String(), fmt.Sprintf("source Raft index %d;", index))) {
			t.Fatalf("backup %d failed: %v", n, err)
		}
		if !ok && (err == nil || report.Len() != 0) {
			t.Fatalf("backup %d failed to reject invalid input", n)
		}
		return report.String()
	}
	for _, bad := range [][]string{
		args[1:], args[:len(args)-1], append(args, "-every", "1s"), append(args, "-keep", "0"),
		append(args, "-dir", dir+"/../bad"), append(args, "-token-file", write(t, "token", "private-admin")),
		append(args, "-o", "xml"), append(args, "-max-duration", "1ns"),
	} {
		if err := scheduledBackup(t.Context(), io.Discard, bad, client); err == nil {
			t.Fatal("invalid arguments accepted")
		}
	}
	lock, err := lockBackups(dir)
	if err != nil {
		t.Fatal(err)
	}
	run(8, false)
	lock.Close()
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	run(8, false)
	if err := os.Chmod(file, 0600); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatal("contacted server with unsafe options")
	}
	if !strings.Contains(run(8, true), "gap first; kept 1; pruned 0") {
		t.Fatal("missing initial recovery point")
	}
	run(9, true)
	list := func() []string {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, e := range entries {
			if e.Name() == "manual.enc" {
				continue
			}
			if !backupName.MatchString(e.Name()) {
				t.Fatal("unexpected file in backup directory")
			}
			names = append(names, filepath.Join(dir, e.Name()))
		}
		return names
	}
	names := list()
	if len(names) != 2 {
		t.Fatal("missing backups")
	}
	first := snapshotRead(t, names[0])
	second := snapshotRead(t, names[1])
	if bytes.Contains(first, []byte("private-")) || bytes.Contains(first, []byte(token)) {
		t.Fatal("unencrypted archive or token in archive")
	}
	runSnapshot(t, true, "verify", "-key-file", key, "-in", names[0])
	run(0, false)
	run(9, false)
	run(8, false)
	// Make the temporary voters fail to start after writing the encrypted candidate.
	tmp := os.TempDir()
	t.Setenv("TMPDIR", file)
	run(10, false)
	t.Setenv("TMPDIR", tmp)
	if len(list()) != 2 || !bytes.Equal(snapshotRead(t, names[0]), first) || !bytes.Equal(snapshotRead(t, names[1]), second) {
		t.Fatal("failure replaced a verified backup")
	}
	before := calls
	snapshotWrite(t, names[0], second)
	run(10, false)
	snapshotWrite(t, names[0], first[:len(first)-1])
	run(10, false)
	snapshotWrite(t, names[0], first)
	if calls != before {
		t.Fatal("did not verify retained points before contacting the cluster")
	}
	if !strings.Contains(run(10, true), "kept 2; pruned 1") {
		t.Fatal("retention report")
	}
	got := list()
	if len(got) != 2 || got[0] != names[1] || !bytes.Equal(snapshotRead(t, got[0]), second) || string(snapshotRead(t, manual)) != "keep" {
		t.Fatal("pruned wrong file")
	}
	var out bytes.Buffer
	legacyArgs := args
	args = append(args, "-authenticate-time")
	for _, n := range []uint64{11, 12} {
		index = n
		if err := scheduledBackup(t.Context(), &out, append(args, "-o", "json"), client); err != nil {
			t.Fatal(err)
		}
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || strings.Contains(out.String(), "private-") || strings.Contains(out.String(), token) {
		t.Fatal("expected two safe reports")
	}
	for i, line := range lines {
		// Check the actual writer's output after the isolated three-voter drill.
		monitor := backupMonitor{path: write(t, "report.json", line+"\n"), maxAge: time.Hour}
		if status := monitor.read(); status.Point == nil || status.Point.Index != uint64(i+11) || len(status.Findings) != 0 {
			t.Fatalf("monitor rejected published backup: %v", status.Findings)
		}
		var r recoveryReport
		if json.Unmarshal([]byte(line), &r) != nil || r.Backup == nil || r.SeedWritten || r.SourceIndex != uint64(i+11) || r.RecoveredIndex <= r.SourceIndex || r.Voters != 3 || r.IsolatedSeconds <= 0 {
			t.Fatal("bad backup drill report")
		}
		b := r.Backup
		if !b.TimeAuthenticated || b.Kept != 2 || b.Pruned != 1 || b.GapSeconds == nil || b.Started.IsZero() || !backupName.MatchString(b.Archive) {
			t.Fatal("missing publication details")
		}
		if _, err := os.Stat(filepath.Join(dir, b.Archive)); err != nil {
			t.Fatal("reported archive missing")
		}
	}
	out.Reset()
	if err := backupStatus(t.Context(), &out, []string{"-dir", dir, "-key-file", key, "-require-authenticated-time", "-max-age", "1h"}); err != nil || !strings.Contains(out.String(), "(authenticated)") {
		t.Fatalf("strict status: %v", err)
	}
	args = legacyArgs
	before = calls
	run(13, false)
	if calls != before {
		t.Fatal("contacted cluster on downgrade")
	}
}
