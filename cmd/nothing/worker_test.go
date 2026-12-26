package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/server"
)

func TestWorkerEnroll(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new")
	var out bytes.Buffer
	issue := func(ip string) error {
		return dispatch(t.Context(), &out, "worker", []string{"enroll", "-dir", dir, "-run", "build/13", ip})
	}
	for _, ip := range []string{"name", "127.0.0.1", "::1", "10.0.0.20:4650", "192.0.2.1"} {
		if issue(ip) == nil {
			t.Fatal("accepted invalid IP")
		}
	}
	if err := issue("10.0.0.20"); err != nil {
		t.Fatal(err)
	}
	line := snapshotRead(t, filepath.Join(dir, "worker.key"))
	if !bytes.HasPrefix(line, []byte("enrolled-10-0-0-20-")) || !bytes.HasSuffix(line, []byte(" build/13\n")) || !server.ValidWorkerToken(string(snapshotRead(t, filepath.Join(dir, "token")))) || out.Len() != 0 {
		t.Fatal("invalid or printed enrollment")
	}
}
func TestWorkspaceCredential(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "worker")
	var out bytes.Buffer
	run := func(pin string) error {
		return dispatch(t.Context(), &out, "worker", []string{"credential", "-dir", dir, "-run", pin, "builder"})
	}
	for _, pin := range []string{"", "build-1", "bad.name/1", "build-1/0", "build-1/01", "build-1/1/2", "build-1/1\n"} {
		if run(pin) == nil {
			t.Fatal("accepted invalid workspace pin")
		}
	}
	if err := run("build-1/123"); err != nil {
		t.Fatal(err)
	}
	if out.Len() != 0 || !bytes.HasSuffix(snapshotRead(t, filepath.Join(dir, "worker.key")), []byte(" build-1/123\n")) {
		t.Fatal("printed credential or omitted workspace pin")
	}
}

func TestWorkerCredential(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "worker")
	var out bytes.Buffer
	run := func(args ...string) error {
		return dispatch(t.Context(), &out, "worker", append([]string{"credential", "-dir", dir}, args...))
	}
	for _, args := range [][]string{nil, {"bad/name"}, {"n1", "n2"}, {"-ttl", "59s", "n1"}, {"-ttl", "721h", "n1"}} {
		if run(args...) == nil {
			t.Fatal("invalid worker credential request accepted")
		}
	}
	before := time.Now().UTC().Add(time.Hour).Truncate(time.Second)
	if err := run("-ttl", "1h", "n1"); err != nil {
		t.Fatal(err)
	}
	after := time.Now().UTC().Add(time.Hour)
	for name, mode := range map[string]os.FileMode{"": 0700, "token": 0600, "worker.key": 0600} {
		if st, err := os.Stat(filepath.Join(dir, name)); err != nil || st.Mode().Perm() != mode {
			t.Fatal("missing or unsafe credential output")
		}
	}
	token := snapshotRead(t, filepath.Join(dir, "token"))
	key := filepath.Join(dir, "worker.key")
	record := snapshotRead(t, key)
	var name, digest, stamp string
	if _, err := fmt.Sscan(string(record), &name, &digest, &stamp); err != nil {
		t.Fatal("invalid record")
	}
	expires, err := time.Parse(time.RFC3339, stamp)
	if err != nil || expires.Before(before) || expires.After(after) || !server.ValidWorkerToken(string(token)) || string(record) != fmt.Sprintf("n1 %x %s\n", sha256.Sum256(token), stamp) {
		t.Fatal("bad worker token, digest, name or expiry")
	}
	ws := server.Workers{"n1": {Address: "10.0.0.21:4650", IP: "10.0.0.21", OS: "linux", Arch: "arm64", CPU: 1000, Memory: 512, Runtimes: []string{"exec"}}}
	if err := ws.Validate("", nil, key); err != nil {
		t.Fatal(err)
	}
	if run("n1") == nil || out.Len() != 0 || !bytes.Equal(record, snapshotRead(t, key)) || !bytes.Equal(token, snapshotRead(t, filepath.Join(dir, "token"))) {
		t.Fatal("printed or overwrote credentials")
	}
}
