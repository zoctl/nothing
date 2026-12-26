package node

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// cgroups hold each instance to its resources, on a Linux node with
// cgroup v2. An instance gets a cgroup under the node's, <parent>/<node>,
// where its limits are, and each of its runs one inside that: all its
// runs share the limits, and nothing a run starts gets away from them.
//
// The tree sits beside systemd's, as containerd's own /k8s.io does, not
// inside the agent's service: systemd leaves it alone, and an agent that
// stops ends its runs itself. After a crash the next agent normally
// ends them, except in handoff mode.
type cgroups struct {
	mount       string // where cgroup2 is mounted
	base        string // the node's, from mount: /<parent>/<node>
	cpu, memory bool   // the controllers instances get
}

// newCgroups makes the node's cgroup and turns on what it can of the cpu
// and memory controllers for the instances' under it.
func newCgroups(mount, parent, node string) (*cgroups, error) {
	b, err := os.ReadFile(filepath.Join(mount, "cgroup.controllers"))
	if err != nil {
		return nil, fmt.Errorf("no cgroup v2 at %s", mount)
	}
	var want []string
	for _, c := range strings.Fields(string(b)) {
		if c == "cpu" || c == "memory" {
			want = append(want, c)
		}
	}
	if len(want) == 0 {
		return nil, fmt.Errorf("%s has no cpu or memory controller", mount)
	}
	node = strings.ReplaceAll(node, "/", "-")
	if node == "" || node == "." || node == ".." {
		node = "node"
	}
	c := &cgroups{mount: mount, base: path.Join("/", parent, node)}
	// From the top down, each level hands the controllers to the next.
	dir := mount
	enable(dir, want)
	for _, seg := range strings.Split(strings.Trim(c.base, "/"), "/") {
		dir = filepath.Join(dir, seg)
		if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
		enable(dir, want)
	}
	on := subtree(dir)
	c.cpu, c.memory = on["cpu"], on["memory"]
	if !c.cpu && !c.memory {
		return nil, fmt.Errorf("%s: can't turn on cpu or memory", dir)
	}
	return c, nil
}

// controllers lists what the node's cgroups hold instances to.
func (c *cgroups) controllers() []string {
	if c == nil {
		return nil
	}
	var out []string
	if c.cpu {
		out = append(out, "cpu")
	}
	if c.memory {
		out = append(out, "memory")
	}
	return out
}

// subtree reads which controllers dir hands to the cgroups under it.
func subtree(dir string) map[string]bool {
	b, _ := os.ReadFile(filepath.Join(dir, "cgroup.subtree_control"))
	on := map[string]bool{}
	for _, c := range strings.Fields(string(b)) {
		on[strings.TrimPrefix(c, "+")] = true
	}
	return on
}

// enable hands controllers to the cgroups under dir: together, or one by
// one when the kernel takes none of them for one it won't.
func enable(dir string, controllers []string) {
	on := subtree(dir)
	var add []string
	for _, c := range controllers {
		if !on[c] {
			add = append(add, "+"+c)
		}
	}
	if len(add) == 0 || cgwrite(dir, "cgroup.subtree_control", strings.Join(add, " ")) == nil {
		return
	}
	for _, c := range add {
		cgwrite(dir, "cgroup.subtree_control", c)
	}
}

func cgwrite(dir, file, value string) error {
	return os.WriteFile(filepath.Join(dir, file), []byte(value), 0o644)
}

// cpuPeriod is cpu.max's period, in microseconds: the kernel's default.
const cpuPeriod = 100000

// cgLimits is what an instance's cgroup holds it to: Weight is its share
// of a busy CPU (cpu.weight, 0 for the default), CPU its cap in
// millicores and Memory its cap in MiB, 0 for none.
type cgLimits struct{ Weight, CPU, Memory int }

// limitsOf reads cgLimits from what a template asks for. A CPU share is
// the millicores reserved over ten, so a whole CPU's is the kernel's
// default, 100, which an instance that reserves none keeps.
func limitsOf(r *spec.Resources) cgLimits {
	var l cgLimits
	l.CPU, l.Memory = r.Caps()
	if r != nil && r.CPU > 0 {
		l.Weight = min(max(r.CPU/10, 1), 10000)
	}
	return l
}

// instance makes, or takes back, name's cgroup with the limits l.
func (c *cgroups) instance(name string, l cgLimits) (*cgroup, error) {
	g := &cgroup{dir: filepath.Join(c.mount, c.base, name), rel: c.base + "/" + name, memory: l.Memory}
	if err := os.Mkdir(g.dir, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, err
	}
	enable(g.dir, c.controllers())
	// Written whatever they are, for a cgroup an earlier agent left.
	if c.cpu {
		weight, quota := "100", "max"
		if l.Weight > 0 {
			weight = strconv.Itoa(l.Weight)
		}
		if l.CPU > 0 {
			// In 64 bits: an int is 32 on linux/arm, and 22 cores or 2 GiB
			// don't fit it once multiplied.
			quota = strconv.FormatInt(max(int64(l.CPU)*cpuPeriod/1000, 1000), 10)
		}
		if err := cgwrite(g.dir, "cpu.weight", weight); err != nil {
			return nil, err
		}
		if err := cgwrite(g.dir, "cpu.max", quota+" "+strconv.Itoa(cpuPeriod)); err != nil {
			return nil, err
		}
	}
	if c.memory {
		limit, swap := "max", "max"
		if l.Memory > 0 {
			limit, swap = strconv.FormatInt(int64(l.Memory)<<20, 10), "0"
		}
		if err := cgwrite(g.dir, "memory.max", limit); err != nil {
			return nil, err
		}
		// Not there without swap accounting, when there's no swap to
		// keep it from either.
		cgwrite(g.dir, "memory.swap.max", swap)
	}
	return g, nil
}

// Empty directories from an old assignment would prevent a later handoff.
// Only rmdir them: if a process races the check, the kernel refuses removal.
func (c *cgroups) prepareHandoff() error {
	if err := c.checkEmpty(); err != nil {
		return err
	}
	if err := pruneEmptyGroups(filepath.Join(c.mount, c.base)); err != nil {
		return err
	}
	return c.checkEmpty()
}

func pruneEmptyGroups(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		child := filepath.Join(dir, entry.Name())
		if err := pruneEmptyGroups(child); err != nil {
			return err
		}
		if err := syscall.Rmdir(child); err != nil {
			return &os.PathError{Op: "rmdir", Path: child, Err: err}
		}
	}
	return nil
}

// sweep ends every instance an earlier agent left in the node's cgroup.
func (c *cgroups) sweep() {
	if c == nil {
		return
	}
	dir := filepath.Join(c.mount, c.base)
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if e.IsDir() {
			removeCgroup(filepath.Join(dir, e.Name()))
		}
	}
}

// checkEmpty reads the kernel's recursive population flag, not just
// cgroup.procs at the root (which usually has no direct members).
func (c *cgroups) checkEmpty() error {
	if c == nil {
		return errors.New("Linux cgroup v2 unavailable")
	}
	data, err := os.ReadFile(filepath.Join(c.mount, c.base, "cgroup.events"))
	if err != nil {
		return err
	}
	seen := false
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "populated" {
			continue
		}
		if seen || len(fields) != 2 || (fields[1] != "0" && fields[1] != "1") {
			return fmt.Errorf("%s: invalid populated field in cgroup.events", c.base)
		}
		if fields[1] == "1" {
			return fmt.Errorf("%s: node cgroup still populated", c.base)
		}
		seen = true
	}
	if !seen {
		return fmt.Errorf("%s: no populated field in cgroup.events", c.base)
	}
	return nil
}

// cgroup is one instance's, with a cgroup inside it for each run, named
// by the run's ID.
type cgroup struct {
	dir    string // on the node
	rel    string // from the mount, as runc takes it
	memory int    // its cap in MiB, for the message when it's hit
}

// path is where a run's cgroup goes, from the mount: what ctr --cgroup
// takes.
func (g *cgroup) path(id string) string { return g.rel + "/" + id }

// leaf makes a run's cgroup, emptied of what an earlier start left, and
// opens it for clone3 to start the run in.
func (g *cgroup) leaf(id string) (*os.File, error) {
	dir := filepath.Join(g.dir, id)
	if err := os.Mkdir(dir, 0o755); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
		killCgroup(dir)
	}
	return os.Open(dir)
}

// add moves a process into a run's cgroup, for a kernel that can't start
// it there.
func (g *cgroup) add(id string, pid int) error {
	return cgwrite(filepath.Join(g.dir, id), "cgroup.procs", strconv.Itoa(pid))
}

// kill ends everything in a run's cgroup, and remove that and the cgroup.
func (g *cgroup) kill(id string)   { killCgroup(filepath.Join(g.dir, id)) }
func (g *cgroup) remove(id string) { removeCgroup(filepath.Join(g.dir, id)) }

// close ends whatever is left of the instance and removes its cgroup.
func (g *cgroup) close() {
	if g != nil {
		removeCgroup(g.dir)
	}
}

// ooms is how many of the instance's processes the kernel has killed for
// memory.
func (g *cgroup) ooms() int {
	if g == nil {
		return 0
	}
	b, _ := os.ReadFile(filepath.Join(g.dir, "memory.events"))
	for line := range strings.SplitSeq(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, "oom_kill "); ok {
			n, _ := strconv.Atoi(strings.TrimSpace(v))
			return n
		}
	}
	return 0
}

// oomMessage says a run was killed for memory, and what its cap is.
func (g *cgroup) oomMessage() string {
	if g.memory > 0 {
		return fmt.Sprintf("out of memory, past its limit of %d MiB", g.memory)
	}
	return "out of memory"
}

// killCgroup ends every process in dir and the cgroups under it: with
// cgroup.kill, or before Linux 5.14 one by one.
func killCgroup(dir string) {
	if f, err := os.OpenFile(filepath.Join(dir, "cgroup.kill"), os.O_WRONLY, 0); err == nil {
		_, err = f.WriteString("1")
		f.Close()
		if err == nil {
			return
		}
	}
	filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		b, _ := os.ReadFile(filepath.Join(p, "cgroup.procs"))
		for _, f := range strings.Fields(string(b)) {
			if pid, err := strconv.Atoi(f); err == nil && pid > 1 && pid != os.Getpid() {
				syscall.Kill(pid, syscall.SIGKILL)
			}
		}
		return nil
	})
}

// removeCgroup ends what runs in dir and removes it, the cgroups under
// it first. A cgroup stays busy until its last process has gone.
func removeCgroup(dir string) {
	killCgroup(dir)
	var rmdir func(string)
	rmdir = func(dir string) {
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if e.IsDir() {
				rmdir(filepath.Join(dir, e.Name()))
			}
		}
		for range 100 {
			if err := os.Remove(dir); !errors.Is(err, syscall.EBUSY) {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	rmdir(dir)
}
