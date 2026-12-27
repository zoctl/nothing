package node

import (
	"os"
	"strconv"
	"strings"
)

// host fills in the node's CPU, memory, load and uptime from /proc.
func host(u *Usage) {
	if b, err := os.ReadFile("/proc/stat"); err == nil {
		u.CPUBusy, u.CPUTotal = parseCPUStat(string(b))
	}
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		u.MemTotal, u.MemUsed = parseMeminfo(string(b))
	}
	if b, err := os.ReadFile("/proc/loadavg"); err == nil {
		u.Load = parseLoad(string(b))
	}
	if b, err := os.ReadFile("/proc/uptime"); err == nil {
		if f := strings.Fields(string(b)); len(f) > 0 {
			u.Uptime, _ = strconv.ParseFloat(f[0], 64)
		}
	}
}

// processes reads every process in /proc, with its cgroup. The node's
// CPU comes from /proc/stat instead of a sum.
func processes() ([]proc, float64) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, 0
	}
	page := os.Getpagesize()
	var out []proc
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		dir := "/proc/" + e.Name()
		b, err := os.ReadFile(dir + "/stat")
		if err != nil {
			continue // gone since the listing
		}
		p, ok := parsePidStat(pid, string(b), page)
		if !ok {
			continue
		}
		if cg, err := os.ReadFile(dir + "/cgroup"); err == nil {
			p.cgroup = string(cg)
		}
		out = append(out, p)
	}
	return out, 0
}

func hostMemory() uint64 {
	b, _ := os.ReadFile("/proc/meminfo")
	total, _ := parseMeminfo(string(b))
	return total
}
