package node

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

// The child exits while the copier is paused. Even if the old image
// observes that exit, it must leave the status available until exec fails.
func TestHandoffExitDuringExec(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	cmd := exec.Command("/bin/sh", "-c", `read x; echo during; exit 19`)
	cmd.Stdin = r
	var log bytes.Buffer
	h, err := startChild(cmd, &launch{Cgroup: &cgroup{dir: t.TempDir()}, ID: "gone", Stdout: &log})
	if err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	defer cmd.Process.Kill()
	if err := checkChild(os.Getpid()); err == nil {
		t.Fatal("accepted non-child")
	}
	err = h.output.handoff(t.Context(), func(int) error {
		if _, err := w.WriteString("go\n"); err != nil {
			return err
		}
		if err := childWaitID(pid, 0); err != nil {
			return err
		}
		return syscall.ENOENT
	})
	if !errors.Is(err, syscall.ENOENT) {
		t.Fatal(err)
	}
	select {
	case <-h.exited:
	case <-time.After(5 * time.Second):
		t.Fatal("exit lost")
	}
	if h.code != 19 || log.String() != "during\n" {
		t.Fatalf("exit %d, log %q", h.code, log.String())
	}
	if h.output.handoff(t.Context(), func(int) error { return nil }) == nil {
		t.Fatal("transferred reaped child")
	}
}
