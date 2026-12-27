package node

import (
	"context"
	"encoding/binary"
	"syscall"
	"time"
)

func hostMemory() uint64 {
	if v, ok := sysctlBytes("hw.memsize", 8); ok {
		return binary.LittleEndian.Uint64(v)
	}
	return 0
}

// host fills in the node's memory and load from sysctl and vm_stat; macOS
// has no CPU counters without cgo, so processes adds up ps's %cpu.
func host(u *Usage) {
	u.MemTotal = hostMemory()
	// struct loadavg { fixpt_t ldavg[3]; long fscale; }
	if v, ok := sysctlBytes("vm.loadavg", 24); ok {
		if scale := float64(binary.LittleEndian.Uint64(v[16:])); scale > 0 {
			for k := range 3 {
				u.Load[k] = float64(binary.LittleEndian.Uint32(v[4*k:])) / scale
			}
		}
	}
	// struct timeval kern.boottime
	if v, ok := sysctlBytes("kern.boottime", 16); ok {
		boot := time.Unix(int64(binary.LittleEndian.Uint64(v)), 0)
		u.Uptime = time.Since(boot).Seconds()
	}
	if out, err := cmdOut("vm_stat"); err == nil {
		u.MemUsed = parseVMStat(out)
	}
}

// processes asks ps for every process, and adds up their %cpu.
func processes() ([]proc, float64) {
	out, err := cmdOut("ps", "-A", "-o", "pid=,ppid=,pgid=,rss=,time=,%cpu=")
	if err != nil {
		return nil, 0
	}
	return parsePS(out)
}

// sysctlBytes reads a binary sysctl n bytes long. syscall.Sysctl drops a
// trailing zero byte, which here is part of the number.
func sysctlBytes(name string, n int) ([]byte, bool) {
	s, err := syscall.Sysctl(name)
	if err != nil || len(s) > n || len(s) < n-1 {
		return nil, false
	}
	b := make([]byte, n)
	copy(b, s)
	return b, true
}

func cmdOut(name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return run(ctx, name, args...)
}
