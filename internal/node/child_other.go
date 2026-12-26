//go:build !linux

package node

import (
	"errors"
	"syscall"
)

// Only process tests run here. The supervisor flag requires Linux.
func checkChild(pid int) error {
	var status syscall.WaitStatus
	if got, err := syscall.Wait4(pid, &status, syscall.WNOHANG, nil); err != nil || got != 0 {
		return errors.New("not a running child")
	}
	return nil
}

func (o *childOutput) wait(_ int, reap func() error) error { return reap() }
