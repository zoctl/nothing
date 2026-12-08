package node

import (
	"os"
	"syscall"
)

// cgroupMount is where Linux mounts cgroup v2.
const cgroupMount = "/sys/fs/cgroup"

// intoCgroup has the process start in f's cgroup (clone3's
// CLONE_INTO_CGROUP), so not even its first child starts outside it.
func intoCgroup(a *syscall.SysProcAttr, f *os.File) bool {
	a.UseCgroupFD, a.CgroupFD = true, int(f.Fd())
	return true
}
