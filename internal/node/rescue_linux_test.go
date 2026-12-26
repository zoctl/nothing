package node

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

type rescuePacket struct {
	Transfer Transfer
	Watch    Watch
}

func TestRescueHandoff(t *testing.T) {
	dir := os.Getenv("NOTHING_TEST_RESCUE_DIR")
	if dir != "" && os.Getenv("NOTHING_TEST_RESCUE_SUPERVISOR") == "1" {
		rescueSupervisor(t, dir)
		return
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestRescueHandoff$")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if dir == "" {
		// Isolate the process-wide subreaper setting. Keep the shell's stdin
		// open across the crash, but let EOF free it if the test fails.
		dir = t.TempDir()
		cmd.Env = append(os.Environ(), "NOTHING_TEST_RESCUE_DIR="+dir, "TMPDIR="+dir)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		defer stdin.Close()
		if err := cmd.Run(); err != nil {
			t.Fatalf("subreaper: %v", err)
		}
		return
	}

	const prSetChildSubreaper = 36
	if _, _, errno := syscall.Syscall6(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0, 0, 0, 0); errno != 0 {
		t.Fatal(errno)
	}
	cmd.Env = append(os.Environ(), "NOTHING_TEST_RESCUE_SUPERVISOR=1")
	cmd.Stdin = os.Stdin
	packet := crashSupervisor(t, cmd)
	x, w := packet.Transfer, packet.Watch
	a := handoffAgent(t, dir, &w)
	t.Cleanup(a.wg.Wait)
	in := w.Objects[1]
	in.Version++
	if a.adopt(ctx, ctx, &x) == nil || len(a.runners) != 0 {
		t.Fatal("adopted changed assignment")
	}
	in.Version--
	if err := a.adopt(ctx, ctx, &x); err != nil {
		t.Fatal(err)
	}
	a.sync(ctx, w.Objects)
	a.mu.Lock()
	r := a.runners[in.Name]
	a.mu.Unlock()
	r.mu.Lock()
	tk := r.tasks["main"]
	ready := r.status.Ready && r.status.Restarts == 0
	r.mu.Unlock()
	tk.mu.Lock()
	h := tk.h
	tk.mu.Unlock()
	if !ready || h == nil || h.cmd.Process.Pid != x.PID {
		t.Fatal("replaced live task after supervisor crash")
	}
	if err := h.signal(syscall.SIGUSR1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "rescued child exit", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		s := a.dirty[in.Name].Status
		return !s.Ready && s.Restarts == 1 && s.Tasks["main"].ExitCode == 17
	})
	waitFor(t, "one restart", func() bool { return strings.Count(readLog(t, a, in.Name, "main"), "before:") == 2 })
	r.stop("test stop")
	<-r.done
	got := readLog(t, a, in.Name, "main")
	if !strings.HasPrefix(got, fmt.Sprintf("before:%d\nafter:%d\nbefore:", x.PID, x.PID)) || r.status.Phase != spec.PhaseStopped || r.status.Restarts != 1 {
		t.Fatalf("log %q phase %s restarts %d", got, r.status.Phase, r.status.Restarts)
	}
}

func crashSupervisor(t *testing.T, cmd *exec.Cmd) rescuePacket {
	t.Helper()
	pair, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_SEQPACKET|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(pair[0])
	peer := os.NewFile(uintptr(pair[1]), "rescue")
	cmd.ExtraFiles = []*os.File{peer}
	err = cmd.Start()
	peer.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	data, control := make([]byte, 64<<10), make([]byte, syscall.CmsgSpace(4))
	var packet rescuePacket
	for {
		n, oob, flags, _, err := syscall.Recvmsg(pair[0], data, control, syscall.MSG_CMSG_CLOEXEC)
		if err == syscall.EINTR {
			continue
		}
		if err != nil || n == 0 || flags&(syscall.MSG_TRUNC|syscall.MSG_CTRUNC) != 0 {
			t.Fatalf("receive transfer: %d bytes, flags %x, %v", n, flags, err)
		}
		if err := json.Unmarshal(data[:n], &packet); err != nil {
			t.Fatal(err)
		}
		messages, err := syscall.ParseSocketControlMessage(control[:oob])
		if err != nil || len(messages) != 1 {
			t.Fatalf("control messages: %v, %v", messages, err)
		}
		fds, err := syscall.ParseUnixRights(&messages[0])
		if err != nil || len(fds) != 1 {
			t.Fatalf("output descriptors: %v, %v", fds, err)
		}
		packet.Transfer.FD = fds[0]
		break
	}
	pid := packet.Transfer.PID
	if err := checkChild(pid); err != syscall.ECHILD {
		t.Fatalf("wait before crash: %v, want ECHILD", err)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); cmd.ProcessState == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("supervisor exit: %v", err)
	}
	if err := checkChild(pid); err != nil {
		t.Fatalf("wait after crash: %v", err)
	}
	return packet
}

func rescueSupervisor(t *testing.T, dir string) {
	// Only this helper should inherit the socket, not the workload.
	syscall.CloseOnExec(3)
	n, in := handoffAssignment()
	w := Watch{Index: 10, Objects: []*spec.Object{n.Object(), in.Object()}}
	a := handoffAgent(t, dir, &w)
	t.Cleanup(a.wg.Wait)
	base := filepath.Join(a.cg.mount, a.cg.base)
	handoffFile(t, filepath.Join(base, "cgroup.procs"), "")
	a.sync(t.Context(), w.Objects)
	waitFor(t, "child ready", func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		in.Status = a.dirty[in.Name].Status
		return in.Status.Ready && in.Status.Tasks["main"].State == "running" && strings.HasPrefix(readLog(t, a, in.Name, "main"), "before:")
	})
	in.Version++
	w.Objects[1] = in.Object()
	a.sync(t.Context(), w.Objects)
	a.mu.Lock()
	clear(a.dirty)
	a.mu.Unlock()
	pid := strconv.Itoa(a.running()[0].pid)
	id := "nothing-" + in.Name + "-main"
	group := filepath.Join(base, in.Name)
	handoffFile(t, filepath.Join(a.cfg.Handoff.proc, pid, "cgroup"), "0::/n1/"+in.Name+"/"+id+"\n")
	handoffFile(t, filepath.Join(group, "cgroup.procs"), "")
	handoffFile(t, filepath.Join(group, "cgroup.kill"), "")
	handoffFile(t, filepath.Join(group, id, "cgroup.kill"), "")
	handoffFile(t, filepath.Join(group, id, "cgroup.procs"), pid+"\n")

	a.cfg.Handoff.Replace = func(ctx context.Context, x Transfer) error {
		// SIGKILL would hide any errors from the fake watch.
		if t.Failed() {
			t.FailNow()
		}
		data, err := json.Marshal(rescuePacket{x, w})
		if err != nil {
			return err
		}
		return x.PassOutput(func(fd int) error {
			if err := syscall.Sendmsg(3, data, syscall.UnixRights(fd), nil, 0); err != nil {
				return err
			}
			// Stay frozen until the subreaper checks its wait rights and kills us.
			<-ctx.Done()
			return ctx.Err()
		})
	}
	a.cfg.Handoff.Rescue = true
	if err := a.checkpoint(t.Context(), &w, w.Index+1); err == nil {
		t.Fatal("accepted stale leader")
	}
	a.cfg.Handoff.BeforeSync = func(floor uint64) error {
		if floor != w.Index {
			t.Fatalf("watch floor %d, want %d", floor, w.Index)
		}
		return nil
	}
	a.watch(t.Context(), t.Context())
	t.Fatal("watch ended before checkpoint")
}
