package agent

import (
	"context"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"
)

// The guard changes process-wide orphan handling, so run it outside the
// test runner. The outer pipe keeps cat alive until ownership is verified.
func TestRescueGuard(t *testing.T) {
	if os.Getenv("NOTHING_TEST_RESCUE_MODE") == "" {
		t.Run("fallback", func(t *testing.T) { t.Setenv("NOTHING_TEST_GUARDED_EXEC", "1"); testGuard(t) })
	}
	testGuard(t)
}

func testGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/proc/self/exe", "-test.run=^TestRescueGuard$")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	fallback := os.Getenv("NOTHING_TEST_GUARDED_EXEC") == "1"
	switch os.Getenv("NOTHING_TEST_RESCUE_MODE") {
	case "":
		cmd.Env = append(os.Environ(), "NOTHING_TEST_RESCUE_MODE=parent")
		in, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		defer in.Close()
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(in, "from cat\n"); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Fatal(err)
		}
	case "shutdown":
		term, stop := signal.NotifyContext(ctx, syscall.SIGTERM)
		defer stop()
		if _, err := os.Stdout.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		<-term.Done()
		if ctx.Err() != nil {
			t.Fatal("no forwarded SIGTERM")
		}
	case "parent":
		checkRescueShutdown(t, ctx)
		parent, peer := rescueTestPair(t)
		cmd.Stdin = os.Stdin
		cmd.ExtraFiles = []*os.File{peer}
		cmd.Env = append(os.Environ(), "NOTHING_TEST_RESCUE_MODE=supervisor")
		r, err := guardSupervisor(ctx, cmd, parent, fallback)
		if err != nil || r == nil {
			t.Fatalf("guard: %v", err)
		}
		defer r.close()
		x, err := r.take()
		if err != nil {
			t.Fatal(err)
		}
		child, err := os.FindProcess(x.Child.PID)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { child.Kill(); child.Wait() }()
		out := os.NewFile(uintptr(x.Child.FD), "output")
		defer out.Close()
		if x.Parent != cmd.Process.Pid || x.Child.Index != 42 || x.Service != "web" {
			t.Fatal("wrong supervisor or watch floor")
		}
		var b [9]byte
		if _, err := io.ReadFull(out, b[:]); err != nil || string(b[:]) != "from cat\n" {
			t.Fatalf("output %q: %v", b, err)
		}
	case "supervisor":
		syscall.CloseOnExec(3)
		sock := os.NewFile(3, "supervisor")
		defer sock.Close()
		out, writer, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()
		defer writer.Close()
		cat := exec.Command("/bin/cat")
		cat.Stdin, cat.Stdout = os.Stdin, writer
		if err := cat.Start(); err != nil {
			t.Fatal(err)
		}
		x := handoffState{Parent: os.Getpid(), Service: "web"}
		x.Child.PID = cat.Process.Pid
		x.Child.Index = 10
		x.Child.PassOutput = func(pass func(int) error) error { return rescueFD(out, pass) }
		for range 2 {
			if err := sendRescue(sock, &x); err != nil {
				t.Fatal(err)
			}
		}
		if err := sendFloor(sock, 42); err != nil {
			t.Fatal(err)
		}
		if fallback {
			os.Exit(2) // failed candidate startup
		}
		if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("bad test mode")
	}
}

func TestRescueClientExecutable(t *testing.T) {
	if !sameRescueClient("/proc/self/exe", os.Getpid()) || sameRescueClient("/bin/sh", os.Getpid()) || sameRescueClient("/proc/self/exe", -1) {
		t.Fatal("expected only the running executable to match")
	}
}

func checkRescueShutdown(t *testing.T, ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	parent, peer := rescueTestPair(t)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	cmd := exec.Command("/proc/self/exe", "-test.run=^TestRescueGuard$")
	cmd.Stdout, cmd.Stderr = w, os.Stderr
	cmd.Env = append(os.Environ(), "NOTHING_TEST_RESCUE_MODE=shutdown")
	cmd.ExtraFiles = []*os.File{peer}
	ready := make(chan error, 1)
	go func() { _, err := io.ReadFull(r, make([]byte, 1)); ready <- err; cancel() }()
	if record, err := guardSupervisor(ctx, cmd, parent, os.Getenv("NOTHING_TEST_GUARDED_EXEC") == "1"); err != nil || record != nil {
		t.Fatalf("shutdown: %v %v", record, err)
	}
	w.Close()
	if err := <-ready; err != nil {
		t.Fatal(err)
	}
}
