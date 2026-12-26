package node

import (
	"os"
	"syscall"
)

func pressurePercent(resource, dir string) (float64, bool) {
	switch resource {
	case "disk":
		var fs syscall.Statfs_t
		if syscall.Statfs(dir, &fs) == nil {
			return diskPercent(fs.Blocks, fs.Bavail)
		}
	case "cpu", "memory", "io":
		if data, err := os.ReadFile("/proc/pressure/" + resource); err == nil {
			return psiPercent(data)
		}
	}
	return 0, false
}
