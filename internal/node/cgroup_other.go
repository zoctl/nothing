//go:build !linux

package node

import (
	"os"
	"syscall"
)

// cgroupMount is empty: only Linux has cgroups.
const cgroupMount = ""

func intoCgroup(*syscall.SysProcAttr, *os.File) bool { return false }
