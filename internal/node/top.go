package node

import (
	"encoding/json"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Usage is what GET /v1/agent/top answers: the node's CPU, memory and
// load, and what each instance running here uses. CPU times are counters
// since boot (or since the process started): a reader takes two and
// divides the difference by the time between them.
type Usage struct {
	Time time.Time `json:"time"`
	CPUs int       `json:"cpus"`
	// CPUBusy and CPUTotal are the seconds every CPU has been busy, and
	// has been at all, since boot. Zero where the OS doesn't count them;
	// CPUPercent (of all CPUs, now) stands in.
	CPUBusy    float64         `json:"cpuBusy,omitempty"`
	CPUTotal   float64         `json:"cpuTotal,omitempty"`
	CPUPercent float64         `json:"cpuPercent,omitempty"`
	Load       [3]float64      `json:"load"`
	MemTotal   uint64          `json:"memTotal,omitempty"` // bytes
	MemUsed    uint64          `json:"memUsed,omitempty"`  // bytes, without the page cache
	Uptime     float64         `json:"uptime,omitempty"`   // seconds
	Procs      int             `json:"procs"`
	Instances  []InstanceUsage `json:"instances"`
}

// InstanceUsage is what one instance's processes use. Procs is 0 when
// they can't be seen from the node (Apple's container runs a VM).
type InstanceUsage struct {
	Name         string     `json:"name"`
	UID          uint64     `json:"uid"`
	CPU          float64    `json:"cpu"`    // live process sum for display, not a cumulative counter
	Memory       uint64     `json:"memory"` // resident bytes
	Procs        int        `json:"procs"`
	CgroupCPU    *CgroupCPU `json:"cgroupCPU,omitempty"`
	CgroupMemory *uint64    `json:"cgroupMemory,omitempty"` // memory.current in bytes, including cache
}

// proc is one process in the node's table.
type proc struct {
	pid, ppid, pgid int
	cpu             float64 // seconds, user and system
	rss             uint64  // bytes
	cgroup          string  // /proc/<pid>/cgroup, Linux only
}

// runProc is one running run of an instance: its child process and the
// tag its container carries.
type runProc struct {
	instance string
	uid      uint64
	pid      int
	id       string  // nothing-<instance>-<run>
	exec     bool    // the exec runtime: the child is the run itself
	cg       *cgroup // only when the instance has one run in a managed cgroup
}

func (a *Agent) top(w http.ResponseWriter, r *http.Request) {
	u := a.Usage()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(u)
}

// Usage reads the node's use now.
func (a *Agent) Usage() *Usage {
	u := &Usage{Time: time.Now(), CPUs: runtime.NumCPU()}
	host(u)
	procs, pct := processes()
	if u.CPUTotal == 0 && u.CPUs > 0 {
		u.CPUPercent = pct / float64(u.CPUs)
	}
	u.Procs = len(procs)
	u.Instances = attribute(a.running(), procs)
	return u
}

// running lists every run started and not yet ended, and an entry with
// no pid for each instance with none, so every instance here shows.
func (a *Agent) running() []runProc {
	a.mu.Lock()
	runners := make([]*runner, 0, len(a.runners))
	for _, r := range a.runners {
		runners = append(runners, r)
	}
	a.mu.Unlock()
	var out []runProc
	for _, r := range runners {
		select {
		case <-r.done:
			continue
		default:
		}
		r.mu.Lock()
		tasks := make([]*task, 0, len(r.tasks))
		for _, tk := range r.tasks {
			tasks = append(tasks, tk)
		}
		r.mu.Unlock()
		n := len(out)
		for _, tk := range tasks {
			tk.mu.Lock()
			h := tk.h
			tk.mu.Unlock()
			if h == nil || h.cmd == nil || h.cmd.Process == nil {
				continue
			}
			rt := ""
			if tk.rt != nil {
				rt = tk.rt.Name()
			}
			p := runProc{instance: r.name, uid: r.uid, pid: h.cmd.Process.Pid,
				id: "nothing-" + r.name + "-" + tk.name, exec: rt == spec.RuntimeExec}
			// A published handle means the runner finished setting up its
			// tasks and cgroup. Don't sample just one of several runs.
			if len(r.tasks) == 1 && tk.name == "main" && (p.exec || rt == spec.RuntimeContainerd) {
				p.cg = r.cg
			}
			out = append(out, p)
		}
		if len(out) == n {
			out = append(out, runProc{instance: r.name, uid: r.uid})
		}
	}
	return out
}

// attribute sums the processes of each instance: for an exec run, its
// process, its group and everything under it; for a container, and an
// exec run on a node with cgroups, the processes in a cgroup named for
// the run. A process counts once.
func attribute(runs []runProc, procs []proc) []InstanceUsage {
	// Each run would otherwise go through the whole table: for its group,
	// or to read every process's cgroup again. The processes are listed
	// by group once, and the cgroups, which many processes share, are
	// numbered so a run reads each one once.
	children := make(map[int][]int, len(procs))
	byPid := make(map[int]*proc, len(procs))
	byGroup := make(map[int][]int, len(procs)) // places in procs, in order
	cgroups := map[string]int{"": 0}
	cgroupOf := make([]int, len(procs))
	var names []string // of the cgroups, by number
	names = append(names, "")
	for i := range procs {
		p := &procs[i]
		byPid[p.pid] = p
		children[p.ppid] = append(children[p.ppid], p.pid)
		byGroup[p.pgid] = append(byGroup[p.pgid], i)
		k, ok := cgroups[p.cgroup]
		if !ok {
			k = len(names)
			cgroups[p.cgroup] = k
			names = append(names, p.cgroup)
		}
		cgroupOf[i] = k
	}
	in := make([]bool, len(names))
	type acc struct {
		InstanceUsage
		seen map[int]bool
		run  runProc
	}
	accs := map[string]*acc{}
	var order []string
	add := func(a *acc, p *proc) {
		if a.seen[p.pid] {
			return
		}
		a.seen[p.pid] = true
		a.CPU += p.cpu
		a.Memory += p.rss
		a.Procs++
	}
	for _, r := range runs {
		a := accs[r.instance]
		if a == nil {
			a = &acc{InstanceUsage: InstanceUsage{Name: r.instance, UID: r.uid}, seen: map[int]bool{}, run: r}
			accs[r.instance] = a
			order = append(order, r.instance)
		} else {
			a.run.cg = nil
		}
		if r.pid <= 0 {
			continue
		}
		if r.exec {
			stack := []int{r.pid}
			for len(stack) > 0 {
				pid := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if p := byPid[pid]; p != nil && !a.seen[pid] {
					add(a, p)
					stack = append(stack, children[pid]...)
				}
			}
			for _, i := range byGroup[r.pid] {
				add(a, &procs[i])
			}
			// And on a node with cgroups, what got away from both.
		}
		any := false
		for k := 1; k < len(names); k++ {
			in[k] = inCgroup(names[k], r.id)
			any = any || in[k]
		}
		if !any {
			continue
		}
		for i := range procs {
			if in[cgroupOf[i]] {
				add(a, &procs[i])
			}
		}
	}
	slices.Sort(order)
	out := make([]InstanceUsage, 0, len(order))
	for _, name := range order {
		a := accs[name]
		if a.run.cg != nil && a.Procs > 0 {
			a.CgroupCPU, a.CgroupMemory = sampleCgroup(a.run, a.seen, byPid)
		}
		out = append(out, a.InstanceUsage)
	}
	return out
}

// inCgroup says whether a /proc/<pid>/cgroup names id as a directory, as
// containerd's /<namespace>/<id> does, or as a systemd scope's
// ...-<id>.scope.
func inCgroup(cgroup, id string) bool {
	for line := range strings.SplitSeq(cgroup, "\n") {
		_, path, ok := strings.Cut(line, "::")
		if !ok {
			// cgroup v1: hierarchy-ID:controllers:path
			parts := strings.SplitN(line, ":", 3)
			if len(parts) != 3 {
				continue
			}
			path = parts[2]
		}
		for seg := range strings.SplitSeq(path, "/") {
			if seg == id || strings.HasSuffix(seg, "-"+id+".scope") || strings.HasSuffix(seg, ":"+id) {
				return true
			}
		}
	}
	return false
}

// The parsers below read what Linux's /proc and macOS's ps and vm_stat
// print; they build everywhere so tests run on either.

// clockTicks is Linux's USER_HZ, 100 on every architecture it runs on.
const clockTicks = 100

// parsePidStat reads /proc/<pid>/stat: the fields after the command,
// which is in parentheses and may hold spaces and parentheses itself.
func parsePidStat(pid int, b string, pageSize int) (proc, bool) {
	i := strings.LastIndexByte(b, ')')
	if i < 0 {
		return proc{}, false
	}
	f := strings.Fields(b[i+1:])
	if len(f) < 22 {
		return proc{}, false
	}
	num := func(k int) float64 { v, _ := strconv.ParseFloat(f[k], 64); return v }
	p := proc{pid: pid, ppid: int(num(1)), pgid: int(num(2)), cpu: (num(11) + num(12)) / clockTicks}
	if rss := num(21); rss > 0 {
		p.rss = uint64(rss) * uint64(pageSize)
	}
	return p, true
}

// parseCPUStat reads the cpu line of /proc/stat: seconds busy and in all.
func parseCPUStat(b string) (busy, total float64) {
	for line := range strings.SplitSeq(b, "\n") {
		f := strings.Fields(line)
		if len(f) < 5 || f[0] != "cpu" {
			continue
		}
		var idle float64
		// user nice system idle iowait irq softirq steal; guest time is
		// in user already.
		for k, s := range f[1:min(len(f), 9)] {
			v, _ := strconv.ParseFloat(s, 64)
			total += v
			if k == 3 || k == 4 {
				idle += v
			}
		}
		return (total - idle) / clockTicks, total / clockTicks
	}
	return 0, 0
}

// parseMeminfo reads /proc/meminfo: total, and used as total less what's
// available.
func parseMeminfo(b string) (total, used uint64) {
	var avail uint64
	for line := range strings.SplitSeq(b, "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		v, _ := strconv.ParseUint(f[1], 10, 64)
		switch f[0] {
		case "MemTotal:":
			total = v << 10
		case "MemAvailable:":
			avail = v << 10
		}
	}
	if avail > total {
		return total, 0
	}
	return total, total - avail
}

// parseLoad reads the first three numbers of /proc/loadavg.
func parseLoad(b string) (load [3]float64) {
	f := strings.Fields(b)
	for k := 0; k < 3 && k < len(f); k++ {
		load[k], _ = strconv.ParseFloat(f[k], 64)
	}
	return load
}

// parsePS reads `ps -A -o pid=,ppid=,pgid=,rss=,time=,%cpu=`, and adds
// up %cpu over every process.
func parsePS(b string) (procs []proc, cpuPercent float64) {
	for line := range strings.SplitSeq(b, "\n") {
		f := strings.Fields(line)
		if len(f) < 6 {
			continue
		}
		pid, err := strconv.Atoi(f[0])
		if err != nil {
			continue
		}
		ppid, _ := strconv.Atoi(f[1])
		pgid, _ := strconv.Atoi(f[2])
		rss, _ := strconv.ParseUint(f[3], 10, 64)
		pct, _ := strconv.ParseFloat(strings.ReplaceAll(f[5], ",", "."), 64)
		cpuPercent += pct
		procs = append(procs, proc{pid: pid, ppid: ppid, pgid: pgid, rss: rss << 10, cpu: parseCPUTime(f[4])})
	}
	return procs, cpuPercent
}

// parseCPUTime reads ps's [[dd-]hh:]mm:ss[.cc].
func parseCPUTime(s string) float64 {
	var days float64
	if d, rest, ok := strings.Cut(s, "-"); ok {
		days, _ = strconv.ParseFloat(d, 64)
		s = rest
	}
	parts := strings.Split(strings.ReplaceAll(s, ",", "."), ":")
	var secs, unit float64 = 0, 1
	for k := len(parts) - 1; k >= 0; k-- {
		v, _ := strconv.ParseFloat(parts[k], 64)
		secs += v * unit
		unit *= 60
	}
	return days*86400 + secs
}

// parseVMStat reads macOS's vm_stat: used is active, wired and
// compressed pages, near what Activity Monitor calls Memory Used.
func parseVMStat(b string) (used uint64) {
	page := uint64(4096)
	for line := range strings.SplitSeq(b, "\n") {
		if _, rest, ok := strings.Cut(line, "page size of "); ok {
			if f := strings.Fields(rest); len(f) > 0 {
				if v, err := strconv.ParseUint(f[0], 10, 64); err == nil {
					page = v
				}
			}
			continue
		}
		name, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch strings.TrimSpace(name) {
		case "Pages active", "Pages wired down", "Pages occupied by compressor":
			v, _ := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(val), "."), 10, 64)
			used += v
		}
	}
	return used * page
}
