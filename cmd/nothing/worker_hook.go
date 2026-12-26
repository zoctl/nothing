package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func checkWorkerHook(hook string) error {
	if !filepath.IsAbs(hook) || filepath.Clean(hook) != hook {
		return errors.New("worker hook needs a clean absolute path")
	}
	info, err := os.Lstat(hook)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&0111 == 0 || info.Mode()&0022 != 0 {
		return errors.New("worker hook needs a regular executable not writable by group or others")
	}
	return nil
}

func runWorkerHook(ctx context.Context, hook, action, dir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if action != "up" && action != "down" {
		return errors.New("invalid worker hook action")
	}
	if err := checkWorkerHook(hook); err != nil {
		return err
	}
	if !hookDir(dir, 0077) {
		return errors.New("worker hook needs an absolute private directory")
	}

	null, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return errors.New("cannot open worker hook streams")
	}
	defer null.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	pid, err := syscall.ForkExec(hook, []string{hook, action, dir}, &syscall.ProcAttr{
		Dir:   dir,
		Env:   []string{"PATH=/usr/bin:/bin"},
		Files: []uintptr{null.Fd(), null.Fd(), null.Fd()},
		Sys:   &syscall.SysProcAttr{Setsid: true},
	})
	if err != nil {
		return errors.New("cannot start worker hook")
	}
	return waitWorkerHook(ctx, pid)
}

func waitWorkerHook(ctx context.Context, pid int) error {
	// Setsid isolates the group. Keep signaling and reaping in one goroutine:
	// once Wait4 reaps the leader its group number could be reused.
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	flags := syscall.WNOHANG
	for {
		if flags != 0 && ctx.Err() != nil {
			if pid > 1 {
				syscall.Kill(-pid, syscall.SIGKILL)
			}
			flags = 0 // Block until the direct child is reaped.
		}
		var status syscall.WaitStatus
		got, err := syscall.Wait4(pid, &status, flags, nil)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return errors.New("cannot wait for worker hook")
		}
		if got == pid {
			if err := ctx.Err(); err != nil {
				return err
			}
			if status.ExitStatus() != 0 {
				return errors.New("worker hook failed")
			}
			return nil
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
	}
}
