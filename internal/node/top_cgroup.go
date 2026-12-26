package node

import (
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// CgroupCPU counts the instance's CPU time, including workers that have
// exited. Keep a missing reading missing across the server's JSON round trip.
type CgroupCPU struct {
	ID        string    `json:"id"`
	Time      time.Time `json:"time"`
	UsageUsec *uint64   `json:"usageUsec,omitempty"`
}

// Inode numbers can recur across boots. Don't pair samples across agents.
var counterSession = sync.OnceValue(rand.Text)

func sampleCgroup(r runProc, seen map[int]bool, byPID map[int]*proc) (*CgroupCPU, *uint64) {
	// The looser matches used for display aren't proof that all the work
	// belongs to the one managed v2 run. Never open paths from /proc.
	if r.exec && !seen[r.pid] {
		return nil, nil
	}
	want := "0::" + r.cg.path(r.id)
	for pid := range seen {
		if strings.TrimSuffix(byPID[pid].cgroup, "\n") != want {
			return nil, nil
		}
	}

	// The instance owns the hierarchical counter. A restart can replace
	// its run underneath it without resetting that counter.
	dir := r.cg.dir
	leaf := filepath.Join(dir, r.id)
	instance, err := os.Lstat(dir)
	if err != nil || !instance.IsDir() {
		return nil, nil
	}
	run, err := os.Lstat(leaf)
	if err != nil || !run.IsDir() {
		return nil, nil
	}
	b, err := os.ReadFile(filepath.Join(dir, "cpu.stat"))
	at := time.Now()
	if err != nil {
		return nil, nil
	}
	// Read inside the same identity checks. CPU-only users don't require
	// a memory controller, so keep a missing gauge distinct from zero.
	var memory *uint64
	if raw, err := os.ReadFile(filepath.Join(dir, "memory.current")); err == nil {
		if n, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64); err == nil {
			memory = &n
		}
	}
	if after, err := os.Lstat(leaf); err != nil || !os.SameFile(run, after) {
		return nil, nil
	}
	if after, err := os.Lstat(dir); err != nil || !os.SameFile(instance, after) {
		return nil, nil
	}
	var usage *uint64
	for line := range strings.SplitSeq(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) == 0 || f[0] != "usage_usec" {
			continue
		}
		if len(f) != 2 || usage != nil {
			return nil, nil
		}
		n, err := strconv.ParseUint(f[1], 10, 64)
		if err != nil {
			return nil, nil
		}
		usage = &n
	}
	if usage == nil {
		return nil, nil
	}
	s := instance.Sys().(*syscall.Stat_t)
	t := run.Sys().(*syscall.Stat_t)
	id := fmt.Sprintf("%s:%d:%d:%d", counterSession(), s.Dev, s.Ino, t.Ino)
	return &CgroupCPU{ID: id, Time: at, UsageUsec: usage}, memory
}
