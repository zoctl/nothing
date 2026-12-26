package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func artifactStore(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestArtifact(t *testing.T) {
	dir := artifactStore(t)
	body := strings.Repeat("\x00build\xff", 65536)
	src := write(t, "app.zgap", body)
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
	stored := filepath.Join(dir, artifactPrefix+sum)
	dst := filepath.Join(t.TempDir(), "out")
	var out bytes.Buffer
	run := func(op string, args ...string) error {
		out.Reset()
		return dispatch(t.Context(), &out, "artifact", append([]string{op, "-dir", dir}, args...))
	}
	if err := run("put", "-sha256", strings.Repeat("0", 64), src); err == nil || out.Len() != 0 {
		t.Fatal("put ignored the supplied digest")
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("failed put left files: %v %v", files, err)
	}
	if err := run("put", src); err != nil || out.String() != sum+"\n" {
		t.Fatalf("put: %v %q", err, out.String())
	}
	if err := run("get", sum, filepath.Join(dir, "copy")); err == nil {
		t.Fatal("get wrote into the store")
	}
	if err := run("get", strings.Repeat("f", 64), dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing digest: %v", err)
	}
	if err := os.Remove(src); err != nil {
		t.Fatal(err)
	}
	if err := run("get", sum, dst); err != nil || out.Len() != 0 {
		t.Fatalf("get: %v", err)
	}
	for _, path := range []string{stored, dst} {
		st, err := os.Stat(path)
		if err != nil || st.Mode().Perm() != 0600 {
			t.Fatalf("mode: %v %v", st, err)
		}
		if data, err := os.ReadFile(path); err != nil || string(data) != body {
			t.Fatalf("contents: %v", err)
		}
	}
	if err := os.WriteFile(stored, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run("get", sum, src); err == nil {
		t.Fatal("accepted corrupt artifact")
	}
	if _, err := os.Lstat(src); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("corrupt get published: %v", err)
	}
	if err := run("put", "-sha256", sum, dst); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run("get", sum, dst); !errors.Is(err, os.ErrExist) {
		t.Fatalf("overwrote destination: %v", err)
	}
	if data, err := os.ReadFile(dst); err != nil || string(data) != "keep" {
		t.Fatal("existing file changed")
	}
}

func TestArtifactMirror(t *testing.T) {
	store, mirror := artifactStore(t), artifactStore(t)
	const body = "build output"
	src := write(t, "app.zgap", body)
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(body)))
	entry := filepath.Join(mirror, artifactPrefix+sum)
	put := func() {
		t.Helper()
		var out bytes.Buffer
		args := []string{"put", "-dir", store, "-mirror", mirror, "-sha256", sum, src}
		if err := dispatch(t.Context(), &out, "artifact", args); err != nil || out.String() != sum+"\n" {
			t.Fatalf("mirrored put: %v %q", err, out.String())
		}
	}
	put()
	old := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(entry, old, old); err != nil {
		t.Fatal(err)
	}
	put()
	local, err := os.Stat(filepath.Join(store, artifactPrefix+sum))
	if err != nil {
		t.Fatal(err)
	}
	remote, err := os.Stat(entry)
	if err != nil || os.SameFile(local, remote) || remote.Mode().Perm() != 0600 || !remote.ModTime().After(old) {
		t.Fatalf("expected independent, refreshed mirror: %v %v", remote, err)
	}
	if err := os.Remove(src); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(store); err != nil {
		t.Fatal(err)
	}
	if err := artifact(t.Context(), io.Discard, []string{"get", "-dir", mirror, sum, src}); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(src); err != nil || string(b) != body {
		t.Fatalf("restore after worker loss: %q %v", b, err)
	}
}

func TestArtifactMirrorRefusals(t *testing.T) {
	store, mirror := artifactStore(t), artifactStore(t)
	src := write(t, "app", "contents")
	missing := filepath.Join(t.TempDir(), "missing")
	shared := artifactStore(t)
	if err := os.Chmod(shared, 0755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(mirror, link); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(t.TempDir(), "parent")
	if err := os.Symlink(filepath.Dir(store), parent); err != nil {
		t.Fatal(err)
	}
	refuse := func(path string, flags ...string) {
		t.Helper()
		args := append([]string{"put", "-dir", store, "-mirror", path}, flags...)
		var out bytes.Buffer
		if err := artifact(t.Context(), &out, append(args, src)); err == nil || out.Len() != 0 {
			t.Fatalf("accepted %v: %v %q", args, err, out.String())
		}
	}
	for _, path := range []string{"", missing, shared, src, link, mirror + "/.", store, filepath.Join(parent, filepath.Base(store))} {
		refuse(path)
	}
	refuse(mirror, "-mirror", mirror)
	refuse(mirror, "-sha256", strings.Repeat("0", 64))
	lock, err := lockPrivateDir(mirror, "artifact")
	if err != nil {
		t.Fatal(err)
	}
	refuse(mirror)
	lock.Close()
	if _, err := os.Lstat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("created missing mirror: %v", err)
	}
	for _, dir := range []string{store, mirror} {
		if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
			t.Fatalf("failed preflight or digest check left files: %v %v", files, err)
		}
	}

	sum := fmt.Sprintf("%x", sha256.Sum256([]byte("contents")))
	entry := filepath.Join(mirror, artifactPrefix+sum)
	if err := os.WriteFile(entry, []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	refuse(mirror)
	if b, err := os.ReadFile(entry); err != nil || string(b) != "corrupt" {
		t.Fatalf("overwrote corrupt mirror entry: %q %v", b, err)
	}
	if err := os.Remove(entry); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(src, entry); err != nil {
		t.Fatal(err)
	}
	refuse(mirror)
	if target, err := os.Readlink(entry); err != nil || target != src {
		t.Fatalf("replaced mirror symlink: %q %v", target, err)
	}
}

func TestArtifactRetention(t *testing.T) {
	dir := artifactStore(t)
	var out bytes.Buffer
	run := func(op string, args ...string) string {
		t.Helper()
		out.Reset()
		if err := artifact(t.Context(), &out, append([]string{op, "-dir", dir}, args...)); err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(out.String())
	}
	src := write(t, "file", "old")
	sum := run("put", src)
	fresh := run("put", write(t, "another", "new"))
	old := filepath.Join(dir, artifactPrefix+sum)
	unused := old + ".other"
	if err := os.WriteFile(unused, nil, 0600); err != nil {
		t.Fatal(err)
	}
	age := func(path string) {
		t.Helper()
		then := time.Now().Add(-time.Hour * 48)
		if err := os.Chtimes(path, then, then); err != nil {
			t.Fatal(err)
		}
	}
	age(old)
	age(unused)
	preview := run("gc", "-older", "24h")
	if !strings.HasPrefix(preview, sum+"\t3\t") || strings.Contains(preview, "\n") {
		t.Fatalf("preview: %q", preview)
	}
	if got := run("ls"); !strings.Contains(got, preview) || !strings.Contains(got, fresh) {
		t.Fatalf("list: %q", got)
	}
	if run("put", src) != sum || run("gc", "-older", "24h", "-apply") != "" {
		t.Fatal("put did not refresh retention")
	}
	age(old)
	run("get", sum, filepath.Join(t.TempDir(), "copy"))
	if got := run("gc", "-older", "24h", "-apply"); !strings.HasPrefix(got, sum+"\t") {
		t.Fatalf("removed: %q", got)
	}
	if _, err := os.Stat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expired entry not removed")
	}
	if _, err := os.Stat(unused); err != nil {
		t.Fatal(err)
	}
	if got := run("ls"); !strings.HasPrefix(got, fresh+"\t") || strings.Contains(got, "\n") {
		t.Fatal(got)
	}
}

func TestArtifactRefusals(t *testing.T) {
	dir := artifactStore(t)
	src := write(t, "app", "contents")
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte("contents")))
	entry := filepath.Join(dir, artifactPrefix+sum)
	dst := filepath.Join(t.TempDir(), "out")
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(src, entry); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"put", "-dir", link, src}, {"put", "-dir", dir, entry}, {"put", "-dir", dir, src},
		{"get", "-dir", dir, sum, dst}, {"get", "-dir", dir, "../other", dst},
		{"ls", "-dir", dir}, {"gc", "-dir", dir, "-older", "1h", "-apply"},
	} {
		if err := artifact(t.Context(), io.Discard, args); err == nil {
			t.Errorf("accepted %v", args)
		}
	}
	if err := os.Remove(entry); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"put", "-dir", dir, "-sha256", "", src}, {"put", "-dir", dir, "-sha256", strings.ToUpper(sum), src},
		{"gc", "-dir", dir, "-apply"}, {"gc", "-dir", dir, "-older", "0s"}, {"gc", "-dir", dir, "-older", "-1s"},
		{"ls", "-dir", dir, "-apply"}, {"put", "-dir", dir, dir},
	} {
		if err := artifact(t.Context(), io.Discard, args); err == nil {
			t.Errorf("accepted %v", args)
		}
	}
	args := []string{"put", "-dir", dir, src}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := artifact(ctx, io.Discard, args); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
	d, err := lockPrivateDir(dir, "artifact")
	if err != nil {
		t.Fatal(err)
	}
	if err := artifact(t.Context(), io.Discard, args); err == nil {
		t.Error("ignored writer lock")
	}
	d.Close()
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := artifact(t.Context(), io.Discard, args); err == nil {
		t.Error("accepted shared store")
	}
}
