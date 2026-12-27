package agent

import (
	"io"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"

	"github.com/zoctl/nothing/internal/node"
)

func rescueTestPair(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	parent, child, err := rescuePair()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		parent.Close()
		child.Close()
	})
	return parent, child
}

func rescueTestChild(t *testing.T) (*rescueRecord, *exec.Cmd, io.WriteCloser) {
	t.Helper()
	parent, child := rescueTestPair(t)
	out, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	defer writer.Close()
	cmd := exec.Command("/bin/cat")
	cmd.Stdout = writer
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	x := &handoffState{Parent: os.Getpid(), Service: "web"}
	x.Child.PID = cmd.Process.Pid
	x.Child.PassOutput = func(pass func(int) error) error {
		syscall.ForkLock.Lock()
		defer syscall.ForkLock.Unlock()
		return rescueFD(out, pass)
	}
	if err := sendRescue(child, x); err != nil {
		t.Fatal(err)
	}
	child.Close()
	r, err := receiveCheckpoint(parent, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.close)
	if _, err := receiveCheckpoint(parent, false); err != io.EOF {
		t.Fatalf("after sender close: got %v, want EOF", err)
	}
	for _, fd := range r.fds {
		flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFD, 0)
		if errno != 0 || flags&syscall.FD_CLOEXEC == 0 {
			t.Fatalf("fd %d: flags %d, errno %v", fd, flags, errno)
		}
	}
	return r, cmd, in
}

func TestFallbackSet(t *testing.T) {
	for _, mode := range []string{"live", "exited peer", "missing pipe", "duplicate"} {
		t.Run(mode, func(t *testing.T) {
			parent, sock := rescueTestPair(t)
			a, _, first := rescueTestChild(t)
			b, peer, second := rescueTestChild(t)
			x := a.state
			x.Child.Peers = []node.Transfer{b.state.Child}
			outputs := []int{a.fds[0], b.fds[0]}
			if mode == "missing pipe" {
				if sendFallback(sock, &x, outputs[:1]) == nil {
					t.Fatal("accepted incomplete set")
				}
				return
			}
			if mode == "duplicate" {
				x.Child.Peers[0].PID = x.Child.PID
			}
			if err := sendFallback(sock, &x, outputs); err != nil {
				t.Fatal(err)
			}
			r, err := receiveCheckpoint(parent, true)
			if mode == "duplicate" {
				if err == nil {
					r.close()
					t.Fatal("accepted duplicate PID")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer r.close()
			if mode == "exited peer" {
				second.Close()
				if err := peer.Wait(); err != nil {
					t.Fatal(err)
				}
				if y, err := r.take(); err == nil || y != nil || len(r.fds) != 0 {
					t.Fatal("took a partial set")
				}
				return
			}
			y, err := r.take()
			if err != nil {
				t.Fatal(err)
			}
			for i, in := range []io.WriteCloser{first, second} {
				fd := []int{y.Child.FD, y.Child.Peers[0].FD}[i]
				out := os.NewFile(uintptr(fd), "taken")
				defer out.Close()
				want := byte('a' + i)
				if _, err := in.Write([]byte{want}); err != nil {
					t.Fatal(err)
				}
				in.Close()
				buf, err := io.ReadAll(out)
				if err != nil || len(buf) != 1 || buf[0] != want {
					t.Fatalf("wrong output %v: %v", buf, err)
				}
			}
		})
	}
}

func TestRescueTake(t *testing.T) {
	r, cmd, in := rescueTestChild(t)
	x, err := r.take()
	if err != nil {
		t.Fatal(err)
	}
	out := os.NewFile(uintptr(x.Child.FD), "rescued-output")
	defer out.Close()
	if _, err := r.take(); err == nil {
		t.Fatal("took the same record twice")
	}
	r.close()
	if x.Child.PID != cmd.Process.Pid || x.Service != "web" || x.Parent != os.Getpid() {
		t.Fatal("rescue changed child or supervisor identity")
	}
	if _, err := io.WriteString(in, "still running\n"); err != nil {
		t.Fatal(err)
	}
	in.Close()
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(out)
	if err != nil || string(b) != "still running\n" {
		t.Fatalf("rescued output: %q, %v", b, err)
	}
}

func TestRescueRejectsStaleChild(t *testing.T) {
	for _, state := range []string{"mismatch", "zombie", "reaped"} {
		t.Run(state, func(t *testing.T) {
			r, cmd, in := rescueTestChild(t)
			switch state {
			case "mismatch":
				r.state.Child.PID = os.Getpid()
			case "zombie":
				in.Close()
				// Wait for exit without reaping. fdinfo still names the child.
				const pPID = 1
				for {
					_, _, errno := syscall.Syscall6(syscall.SYS_WAITID, pPID, uintptr(cmd.Process.Pid), 0, syscall.WEXITED|syscall.WNOWAIT, 0, 0)
					if errno == syscall.EINTR {
						continue
					}
					if errno != 0 {
						t.Fatal(errno)
					}
					break
				}
			case "reaped":
				in.Close()
				if err := cmd.Wait(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := r.take(); err == nil {
				t.Fatal("accepted stale child")
			}
			if state == "zombie" {
				if err := cmd.Wait(); err != nil {
					t.Fatalf("take consumed the exit status: %v", err)
				}
			}
		})
	}
}

func TestRescueMalformed(t *testing.T) {
	const record = `{"Child":{"PID":42}}`
	for _, tc := range []struct {
		name, body string
		reader     bool
		writers    int
	}{
		{"missing rights", record, false, 0},
		{"short rights", record, false, 1},
		{"truncated rights", record, true, 2},
		{"invalid JSON", "{", true, 1},
		{"truncated JSON", record + strings.Repeat(" ", handoffLimit), true, 1},
		{"write end", record, false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, child := rescueTestPair(t)
			// Any leaked copy of the writer would turn EOF into EAGAIN.
			var pipe [2]int
			if err := syscall.Pipe2(pipe[:], syscall.O_CLOEXEC|syscall.O_NONBLOCK); err != nil {
				t.Fatal(err)
			}
			defer syscall.Close(pipe[0])
			var fds []int
			if tc.reader {
				fds = append(fds, pipe[0])
			}
			for range tc.writers {
				fds = append(fds, pipe[1])
			}
			var rights []byte
			if len(fds) != 0 {
				rights = syscall.UnixRights(fds...)
			}
			err := rescueFD(child, func(fd int) error {
				return syscall.Sendmsg(fd, []byte(tc.body), rights, nil, syscall.MSG_DONTWAIT)
			})
			syscall.Close(pipe[1])
			if err != nil {
				t.Fatal(err)
			}
			child.Close()
			if r, err := receiveCheckpoint(parent, false); err == nil || err == io.EOF {
				r.close()
				t.Fatalf("expected malformed packet, got %v", err)
			}
			if n, err := syscall.Read(pipe[0], make([]byte, 1)); n != 0 || err != nil {
				t.Fatalf("expected EOF after rejecting descriptors, got %d, %v", n, err)
			}
		})
	}
}
