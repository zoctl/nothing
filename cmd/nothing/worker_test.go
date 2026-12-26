package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

func TestWorkerRetire(t *testing.T) {
	for command, name := range map[string]string{"credential": "builder", "enroll": "10.0.0.20"} {
		t.Run(command, func(t *testing.T) {
			dir := t.TempDir()
			issued := filepath.Join(dir, "issued")
			key := filepath.Join(issued, "worker.key")
			keys := filepath.Join(dir, "worker.keys")
			next := keys + ".new"
			var out bytes.Buffer
			run := func(args ...string) error {
				return dispatch(t.Context(), &out, "worker", args)
			}
			if err := run(command, "-dir", issued, "-run", "build/13", name); err != nil {
				t.Fatal(err)
			}
			record := string(snapshotRead(t, key))
			policy, want := strings.TrimSpace(record), ""
			if command == "credential" {
				before := fmt.Sprintf("\r\n  keep\t%x  2000-01-01T00:00:00Z \r\n", sha256.Sum256([]byte("a")))
				after := fmt.Sprintf(" \t\nother %x 2099-02-01T00:00:00Z build/14", sha256.Sum256([]byte("b")))
				policy = before + "\t" + strings.ReplaceAll(policy, " ", "\t") + " \r\n" + after
				want = before + after
			}
			snapshotWrite(t, keys, []byte(policy))
			retire := func(dst string) error {
				return run("retire", "-key", key, "-keys", keys, "-out", dst)
			}
			if err := retire(next); err != nil {
				t.Fatal(err)
			}
			if st, err := os.Stat(next); err != nil || st.Mode().Perm() != 0600 || string(snapshotRead(t, next)) != want {
				t.Fatal("wrong replacement contents or permissions")
			}
			for _, dst := range []string{next, key, keys} {
				if retire(dst) == nil {
					t.Fatal("accepted existing output")
				}
			}
			if out.Len() != 0 || string(snapshotRead(t, key)) != record || string(snapshotRead(t, keys)) != policy || string(snapshotRead(t, next)) != want {
				t.Fatal("printed credentials or changed an existing file")
			}
		})
	}
}

func TestWorkerRetireErrors(t *testing.T) {
	dir := t.TempDir()
	key, keys := filepath.Join(dir, "worker.key"), filepath.Join(dir, "worker.keys")
	next := keys + ".new"
	token, record, err := server.WorkerCredential("builder", time.Hour, "build/13")
	if err != nil {
		t.Fatal(err)
	}
	digest := strings.Fields(record)[1]
	snapshotWrite(t, key, []byte(record))
	snapshotWrite(t, keys, []byte(record))
	args := []string{"retire", "-key", key, "-keys", keys, "-out", next}
	reject := func(args ...string) {
		t.Helper()
		var out bytes.Buffer
		err := dispatch(t.Context(), &out, "worker", args)
		if err == nil || out.Len() != 0 || strings.Contains(err.Error(), digest) || strings.Contains(err.Error(), token) {
			t.Fatal("accepted invalid retirement or leaked a credential")
		}
		if _, err := os.Lstat(next); !os.IsNotExist(err) {
			t.Fatal("published invalid replacement")
		}
	}
	reject(args[:5]...)
	reject(append(args, "-key", key)...)
	reject(append(args, token)...)
	snapshotWrite(t, keys, []byte(record+record))
	reject(args...)
	snapshotWrite(t, key, []byte(token))
	snapshotWrite(t, keys, []byte(record))
	reject(args...)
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
