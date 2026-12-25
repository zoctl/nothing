package agent

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestLiveControl(t *testing.T) {
	file := filepath.Join(t.TempDir(), "version")
	const path = "/bin/sh"
	cmd := exec.CommandContext(t.Context(), path, "-c", "read line")
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	check := func(pid string, want bool) {
		t.Helper()
		if err := os.WriteFile(file+".pid", []byte(pid), 0600); err != nil {
			t.Fatal(err)
		}
		if liveControl(path, file) != want || liveControl(file+".pid", file) {
			t.Errorf("control PID %s, want live %t only for its executable", pid, want)
		}
	}
	check("", false)
	check(fmt.Sprint(os.Getpid()), false)
	pid := fmt.Sprint(cmd.Process.Pid)
	check(pid, true)
	if _, err := fmt.Fprintln(in, "done"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	check(pid, false)
}
