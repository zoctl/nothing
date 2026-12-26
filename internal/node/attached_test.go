package node

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
 'tasks ls') echo 'TASK PID STATUS'; echo "$(cat id) 999999 RUNNING";;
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
	dir := t.TempDir()
	c := fakeAttached(t, dir)
	handoffFile(t, filepath.Join(dir, "id"), "earlier")
	if c.prepareAttached(&launch{Cgroup: &cgroup{}, User: attachedRun().User, Dir: dir}) == nil {
		t.Fatal("ignored existing container")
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
}
