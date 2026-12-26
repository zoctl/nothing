package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func workerHookScript(t *testing.T, body string) string {
	t.Helper()
	hook := filepath.Join(t.TempDir(), "private-hook script")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\nset -eu\n"+body), 0700); err != nil {
		t.Fatal(err)
	}
	return hook
}

func workerHookTestDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "worker ; exit 1")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestWorkerHookInvocation(t *testing.T) {
	t.Setenv("PATH", "/untrusted")
	t.Setenv("NOTHING_TOKEN", "private-token")
	t.Setenv("NOTHING_CONFIG", "private-config")
	t.Setenv("OTHER_SECRET", "private-value")
	dir := workerHookTestDir(t)
	hook := workerHookScript(t, `
[ "$#" = 2 ]
[ "$PATH" = /usr/bin:/bin ]
[ -z "${NOTHING_TOKEN+x}${NOTHING_CONFIG+x}${OTHER_SECRET+x}" ]
if read -r line; then exit 1; fi
printf '%s\n%s\n' "$1" "$2" > call
`)
	for _, action := range []string{"up", "down"} {
		if err := runWorkerHook(t.Context(), hook, action, dir); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(filepath.Join(dir, "call"))
		if err != nil || string(got) != action+"\n"+dir+"\n" {
			t.Fatalf("call = %q, %v", got, err)
		}
	}
}

func TestWorkerHookRejectsUnsafeInputs(t *testing.T) {
	hook := workerHookScript(t, "exit 0\n")
	dir := workerHookTestDir(t)
	link := hook + ".link"
	if err := os.Symlink(hook, link); err != nil {
		t.Fatal(err)
	}
	dirLink := filepath.Join(dir, "private-link")
	if err := os.Symlink(dir, dirLink); err != nil {
		t.Fatal(err)
	}
	reject := func(path, action, work string) {
		t.Helper()
		err := runWorkerHook(t.Context(), path, action, work)
		if err == nil || strings.Contains(err.Error(), "private-") || strings.Contains(err.Error(), dir) {
			t.Fatalf("accepted or disclosed input: %v", err)
		}
	}
	reject(hook, "private-action", dir)
	reject(filepath.Base(hook), "up", dir)
	reject(filepath.Dir(hook)+"/./"+filepath.Base(hook), "up", dir)
	reject(hook+".missing", "up", dir)
	reject(link, "up", dir)
	reject(dir, "up", dir)
	reject(hook, "up", ".")
	reject(hook, "up", filepath.Join(dir, "missing"))
	reject(hook, "up", hook)
	reject(hook, "up", dirLink)
	if err := os.Chmod(dir, 0750); err != nil {
		t.Fatal(err)
	}
	reject(hook, "up", dir)
	dir = workerHookTestDir(t)
	for _, mode := range []os.FileMode{0600, 0720, 0702} {
		if err := os.Chmod(hook, mode); err != nil {
			t.Fatal(err)
		}
		reject(hook, "up", dir)
	}
}

func TestWorkerHookFailure(t *testing.T) {
	dir := workerHookTestDir(t)
	hook := workerHookScript(t, "echo private-output\necho private-error >&2\nexit 42\n")
	check := func() {
		t.Helper()
		err := runWorkerHook(t.Context(), hook, "down", dir)
		if err == nil || strings.Contains(err.Error(), "private-") || strings.Contains(err.Error(), dir) {
			t.Fatalf("missing or unsanitized error: %v", err)
		}
	}
	check()
	// An executable without a shebang must not fall back to a shell.
	if err := os.WriteFile(hook, []byte("exit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestWorkerHookAlreadyCanceled(t *testing.T) {
	dir := workerHookTestDir(t)
	hook := workerHookScript(t, ": > started\n")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := runWorkerHook(ctx, hook, "up", dir); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "started")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("started a canceled hook")
	}
}

func TestWorkerHookDeadline(t *testing.T) {
	dir := workerHookTestDir(t)
	hook := workerHookScript(t, "exec sleep 10\n")
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := runWorkerHook(ctx, hook, "down", dir); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestWorkerHookCancelGroup(t *testing.T) {
	// EOF proves the descendant stopped even if its new parent hasn't reaped it.
	dir := workerHookTestDir(t)
	pipe := filepath.Join(dir, "alive")
	if err := syscall.Mkfifo(pipe, 0600); err != nil {
		t.Fatal(err)
	}
	fd, err := syscall.Open(pipe, syscall.O_RDONLY|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	hook := workerHookScript(t, `
( echo "$$"; exec sleep 10 ) > alive &
wait
`)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runWorkerHook(ctx, hook, "up", dir) }()

	read := func(eof bool) string {
		t.Helper()
		var buf [32]byte
		for end := time.Now().Add(2 * time.Second); time.Now().Before(end); {
			n, err := syscall.Read(fd, buf[:])
			if err == nil && (n == 0) == eof {
				return strings.TrimSpace(string(buf[:n]))
			}
			if err != nil && err != syscall.EAGAIN && err != syscall.EINTR {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for hook pipe (EOF=%v)", eof)
		return ""
	}
	pid, err := strconv.Atoi(read(false))
	if err != nil || pid <= 1 {
		t.Fatal("invalid hook pid")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("hook did not stop")
	}
	if err := syscall.Kill(pid, 0); err != syscall.ESRCH {
		t.Fatal("hook not reaped")
	}
	read(true)
}
