package node

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A run that leaves a process in the background, holding its output, has
// ended when it exits: with its own exit code, and the one it left is
// killed with its group rather than waited for.
func TestRunEndsWithItsProcess(t *testing.T) {
	defer func(d time.Duration) { outputWait = d }(outputWait)
	outputWait = 200 * time.Millisecond
	dir := t.TempDir()
	h, err := execRuntime{}.Start(&launch{ID: "nothing-job-main", Dir: dir, Stdout: io.Discard, Stderr: io.Discard,
		Args: []string{"/bin/sh", "-c", "sleep 60 & echo $! > child; exit 3"}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.exited:
	case <-time.After(10 * time.Second):
		h.kill()
		t.Fatal("the run hasn't ended 10s after its process exited")
	}
	if h.code != 3 {
		t.Errorf("exit code %d, want 3", h.code)
	}
	b, err := os.ReadFile(filepath.Join(dir, "child"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "what it left to be killed", func() bool { return syscall.Kill(pid, 0) != nil })
}
