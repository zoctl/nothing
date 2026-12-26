package node

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// Keep the read end ourselves: cmd.Wait owns and closes os/exec's copy
// pipes. A supervisor replacing itself in place is still the child's parent.
type childOutput struct {
	mu      sync.Mutex // serializes the last drain with handoff
	exiting bool
	pipe    *os.File
	log     io.Writer
	done    chan error
}

func startChild(cmd *exec.Cmd, l *launch) (*handle, error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer w.Close()
	cmd.Stdout, cmd.Stderr = w, w
	if err := cmd.Start(); err != nil {
		r.Close()
		return nil, err
	}
	return trackChild(cmd, r, l, cmd.Wait), nil
}

func trackChild(cmd *exec.Cmd, pipe *os.File, l *launch, wait func() error) *handle {
	output := &childOutput{pipe: pipe, log: l.Stdout}
	output.copyLogs()
	h := &handle{cmd: cmd, exited: make(chan struct{}), output: output}
	h.signal = func(sig syscall.Signal) error { return cmd.Process.Signal(sig) }
	// A late timeout must not kill a replacement in the same leaf.
	// The waiter removes any descendants before allowing another start.
	h.kill = func() { cmd.Process.Kill() }
	if ac := l.attached; ac != nil {
		h.attached = ac
		h.signal = ac.signal
		h.kill = func() { ac.signal(syscall.SIGKILL) }
	}
	go func() {
		err := output.wait(cmd.Process.Pid, wait)
		if cmd.ProcessState != nil {
			h.code = cmd.ProcessState.ExitCode()
		} else if err != nil {
			h.code = -1
		}
		output.mu.Lock()
		defer output.mu.Unlock()
		if ac := h.attached; ac != nil {
			ac.runtime.Cleanup(ac.id, l.Dir)
			l.handoff.owned.Delete(ac.id)
		}
		// Only this cgroup, never a process group number after reaping its leader.
		l.Cgroup.remove(l.ID)
		select {
		case <-output.done:
		case <-time.After(outputWait):
			pipe.Close()
			<-output.done
		}
		pipe.Close()
		close(h.exited)
	}()
	return h
}

func (o *childOutput) copyLogs() {
	o.done = make(chan error, 1)
	go func() {
		_, err := io.Copy(o.log, o.pipe)
		// A failed writer must not leave a child blocked on an unread pipe.
		if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
			o.pipe.Close()
		}
		o.done <- err
	}()
}

// Stop copying between writes. A failed exec resumes on the same pipe,
// including bytes written during the attempt. Only the duplicate survives exec.
func (o *childOutput) handoff(ctx context.Context, replace func(fd int) error) error {
	return passOutputs(ctx, []*childOutput{o}, func(fds []int) error { return replace(fds[0]) })
}

// Pause every reader before taking ForkLock once. Never wait for a log
// writer while holding it or allow a concurrent fork to inherit a duplicate.
func passOutputs(ctx context.Context, outputs []*childOutput, replace func([]int) error) error {
	var pause func(int) error
	pause = func(i int) error {
		if i < len(outputs) {
			return outputs[i].pause(ctx, func() error { return pause(i + 1) })
		}
		syscall.ForkLock.Lock()
		defer syscall.ForkLock.Unlock()
		fds := make([]int, len(outputs))
		for i, o := range outputs {
			fd, err := o.duplicate()
			if err != nil {
				return err
			}
			defer syscall.Close(fd)
			fds[i] = fd
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return replace(fds)
	}
	return pause(0)
}

func (o *childOutput) pause(ctx context.Context, next func() error) error {
	if !o.mu.TryLock() {
		return errors.New("child exiting")
	}
	if o.exiting {
		o.mu.Unlock()
		return errors.New("child exiting")
	}
	if err := o.pipe.SetReadDeadline(time.Now()); err != nil {
		o.mu.Unlock()
		return err
	}
	resume := func(err error) {
		defer o.mu.Unlock()
		if errors.Is(err, os.ErrDeadlineExceeded) {
			o.pipe.SetReadDeadline(time.Time{})
			o.copyLogs()
		} else {
			o.done <- err
		}
	}
	select {
	case err := <-o.done:
		defer resume(err)
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			return errors.New("child output ended")
		}
	case <-ctx.Done():
		// A stuck log write ignores the read deadline. Don't keep the
		// agent locks or attempt exec when it eventually finishes.
		go func() { resume(<-o.done) }()
		return ctx.Err()
	}
	return next()
}

func (o *childOutput) duplicate() (int, error) {
	raw, err := o.pipe.SyscallConn()
	if err != nil {
		return -1, err
	}
	var fd int
	var dupErr error
	if err := raw.Control(func(f uintptr) { fd, dupErr = syscall.Dup(int(f)) }); err != nil {
		return -1, err
	}
	if dupErr != nil {
		return -1, dupErr
	}
	if fd < 3 {
		syscall.Close(fd)
		return -1, errors.New("missing standard descriptors")
	}
	return fd, nil
}

// Only accept a direct child in its own process group. Called
// in the new image, before any competing waiter for this PID.
func inheritedChild(pid, fd int) (*os.Process, *os.File, error) {
	if pid <= 1 || fd < 3 {
		return nil, nil, errors.New("invalid inherited child")
	}
	syscall.CloseOnExec(fd)
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFL, 0)
	if errno != 0 || flags&syscall.O_ACCMODE != syscall.O_RDONLY {
		syscall.Close(fd)
		return nil, nil, errors.New("expected pipe reader")
	}
	var st syscall.Stat_t
	if syscall.Fstat(fd, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO {
		syscall.Close(fd)
		return nil, nil, errors.New("expected inherited pipe")
	}
	if err := syscall.SetNonblock(fd, true); err != nil {
		syscall.Close(fd)
		return nil, nil, err
	}
	pipe := os.NewFile(uintptr(fd), "child-output")
	pgid, err := syscall.Getpgid(pid)
	if err != nil || pgid != pid {
		pipe.Close()
		return nil, nil, errors.New("child group changed")
	}
	if err := checkChild(pid); err != nil {
		pipe.Close()
		return nil, nil, err
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		pipe.Close()
		return nil, nil, err
	}
	return p, pipe, nil
}

func resumeChild(p *os.Process, pipe *os.File, l *launch) *handle {
	cmd := &exec.Cmd{Process: p}
	return trackChild(cmd, pipe, l, func() error {
		var err error
		cmd.ProcessState, err = p.Wait()
		return err
	})
}
