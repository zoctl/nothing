package node

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func attachedRun() spec.Run {
	return spec.Run{Runtime: spec.RuntimeContainerd, Image: "registry.example.com/app@sha256:" + strings.Repeat("a", 64), User: fmt.Sprintf("%d:%d", max(1, os.Getuid()), max(1, os.Getgid()))}
}

func TestContainerdHandoff(t *testing.T) {
	t.Setenv("NOTHING_TEST_CHILD_CTR", "1")
	t.Setenv("NOTHING_TEST_HANDOFF_CGROUP", "0")
	TestChildHandoff(t)
}

// ctr is a real attached child; the shim's task is simulated in proc.
func fakeAttached(t *testing.T, dir string) containerd {
	t.Helper()
	path := filepath.Join(dir, "ctr")
	if os.Getenv("NOTHING_TEST_TRANSFER") == "" {
		handoffFile(t, path, `#!/bin/sh
set -eu
cd "${0%/*}"
test "$1 $2" = '-n private'
shift 2
echo "$*" >> calls
case "$1 $2" in
 'images ls') echo present;;
 'containers ls') if test -f id; then cat id; fi;;
 'run --rm')
  for arg; do
    case "$arg" in
      nothing.id=*) echo "${arg#*=}" > label;;
      *@sha256:*) echo "$arg" > image;;
      nothing-handoff-*) echo "$arg" > id;;
    esac
  done
  echo $$ > pid
  trap 'echo after:$$ >&2; exit 17' USR1
  trap 'exit 0' TERM
  echo before:$$
  i=0; while test "$i" -lt 200; do sleep 0.1; i=$((i+1)); done;;
 'containers info')
  test "$3" = "$(cat id)"
  printf '{"ID":"%s","Image":"%s","Labels":{"nothing.id":"%s"}}\n' "$3" "$(cat image)" "$(cat label)";;
 'tasks ls')
  if test -f block-tasks; then exec sleep 10; fi
  if test -f tasks; then cat tasks; exit 0; fi
  printf 'TASK\tPID    STATUS\n'
  if test -f fail-tasks; then exit 1; fi
  if test -f id; then echo "$(cat id) 999999 RUNNING"; fi;;
 'tasks kill') test "$5" = "$(cat id)"; case "$4" in SIGUSR1|SIGTERM) kill -"${4#SIG}" "$(cat pid)";; esac;;
 'tasks rm') :;;
 'containers rm') test "$3" = "$(cat id)"; rm id;;
 *) exit 1;;
esac
`)
		if err := os.Chmod(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	return containerd{ctr: path, namespace: "private"}
}

func TestHandoffInventory(t *testing.T) {
	dir := t.TempDir()
	c := fakeAttached(t, dir)
	handoffFile(t, filepath.Join(dir, "id"), "a\nb\n")
	handoffFile(t, filepath.Join(dir, "tasks"), "TASK PID STATUS\nb 42 RUNNING\na 43 RUNNING\n")
	l := &launch{Cgroup: &cgroup{}, User: attachedRun().User, Dir: dir, handoff: &Handoff{}}
	l.handoff.owned.Store("a", true)
	if c.prepareAttached(l) == nil {
		t.Fatal("launched alongside unowned container")
	}
	l.handoff.owned.Store("b", true)
	if err := c.prepareAttached(l); err != nil {
		t.Fatal(err)
	}
	tasks, err := c.inventory(t.Context(), func(string) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	children := []Transfer{{Container: containerIdentity{ID: "a", PID: 43}}, {}, {Container: containerIdentity{ID: "b", PID: 42}}}
	if err := checkContainers(tasks, children); err != nil {
		t.Fatal(err)
	}
	if checkContainers(tasks, children[:1]) == nil {
		t.Fatal("missed extra task")
	}
	children[2] = children[0]
	if checkContainers(tasks, children) == nil {
		t.Fatal("accepted duplicate ID")
	}
}
func TestHandoffContainerRestrictions(t *testing.T) {
	for _, change := range []func(*spec.Run){
		func(r *spec.Run) { r.User = "0:1" },
		func(r *spec.Run) { r.User = "1:0" },
		func(r *spec.Run) { r.User = "1" },
		func(r *spec.Run) { r.User = "01:1" },
		func(r *spec.Run) { r.Runtime = "" },
		func(r *spec.Run) { r.Image = "example:latest" },
		func(r *spec.Run) { r.Image += "9" },
	} {
		r := attachedRun()
		change(&r)
		if transferRun(r) {
			t.Fatal("accepted", r)
		}
	}
}

func TestHandoffNamespace(t *testing.T) {
	for _, tc := range []struct{ name, file, value string }{
		{"container", "id", "earlier"},
		{"running", "tasks", "TASK PID STATUS\norphan 123 RUNNING\n"},
		{"stopped", "tasks", "TASK PID STATUS\norphan 0 STOPPED\n"},
		{"bad header", "tasks", "TASK PID STATE\n"},
		{"split header", "tasks", "TASK PID\nSTATUS\n"},
		{"empty output", "tasks", ""},
		{"failed inspection", "fail-tasks", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			c := fakeAttached(t, dir)
			handoffFile(t, filepath.Join(dir, tc.file), tc.value)
			l := &launch{Cgroup: &cgroup{}, User: attachedRun().User, Dir: dir}
			if err := c.prepareAttached(l); err == nil || !strings.Contains(err.Error(), "empty namespace") || l.attached != nil {
				t.Fatal("fresh launch should refuse", err)
			}
			a := handoffAgent(t, dir, &Watch{})
			a.cfg.Runtimes = []Runtime{c}
			kill := filepath.Join(a.cg.mount, a.cg.base, "leftover", "cgroup.kill")
			handoffFile(t, kill, "untouched")
			if err := a.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "empty namespace") {
				t.Fatal("cold startup should refuse before sweep", err)
			}
			if got, err := os.ReadFile(kill); err != nil || string(got) != "untouched" {
				t.Fatal("swept unknown task")
			}
			want := "containers ls -q\n"
			if tc.file != "id" {
				want += "tasks ls\n"
			}
			if calls, err := os.ReadFile(filepath.Join(dir, "calls")); err != nil || string(calls) != want+want {
				t.Fatalf("unexpected ctr calls: %q (%v)", calls, err)
			}
		})
	}
}

func TestHandoffTaskInspectionCanceled(t *testing.T) {
	dir := t.TempDir()
	c := fakeAttached(t, dir)
	handoffFile(t, filepath.Join(dir, "block-tasks"), "")
	a := handoffAgent(t, dir, &Watch{})
	a.cfg.Runtimes = []Runtime{c}
	kill := filepath.Join(a.cg.mount, a.cg.base, "leftover", "cgroup.kill")
	handoffFile(t, kill, "untouched")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	waitFor(t, "task inspection", func() bool {
		calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
		return strings.Contains(string(calls), "tasks ls\n")
	})
	cancel()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "empty namespace") {
			t.Fatal("canceled inspection should refuse startup", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("task inspection ignored cancellation")
	}
	if got, err := os.ReadFile(kill); err != nil || string(got) != "untouched" {
		t.Fatal("swept unknown task")
	}
}
