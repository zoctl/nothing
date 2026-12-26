package node

import "syscall"

// Linux accepts a nil siginfo when only the wait result matters. WNOWAIT
// leaves the exit status with the kernel, even if the parent execs now.
func childWaitID(pid int, flags uintptr) error {
	const pPID = 1
	for {
		_, _, err := syscall.Syscall6(syscall.SYS_WAITID, pPID, uintptr(pid), 0, syscall.WEXITED|syscall.WNOWAIT|flags, 0, 0)
		if err == syscall.EINTR {
			continue
		}
		if err != 0 {
			return err
		}
		return nil
	}
}

func checkChild(pid int) error { return childWaitID(pid, syscall.WNOHANG) }

func (o *childOutput) wait(pid int, reap func() error) error {
	// Don't block a handoff while the child lives. Once it exits, either
	// this image reaps it or its successor does, never both.
	// If waitid is blocked by the host, disable handoff before the
	// potentially blocking reap, just as for an exit notification.
	_ = childWaitID(pid, 0)
	o.mu.Lock()
	o.exiting = true
	o.mu.Unlock()
	return reap()
}
