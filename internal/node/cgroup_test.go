package node

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// fakeCgroups is a directory laid out as a cgroup v2 mount offering
// controllers. Its files are plain ones: what the agent writes stays
// there to be read, and cgroups aren't removed.
func fakeCgroups(t *testing.T, controllers string) string {
	t.Helper()
	mount := t.TempDir()
	if err := os.WriteFile(filepath.Join(mount, "cgroup.controllers"), []byte(controllers+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return mount
}

func readCg(t *testing.T, dir, file string) string {
	t.Helper()
	b, _ := os.ReadFile(filepath.Join(dir, file))
	return strings.TrimSpace(string(b))
}

// The node's cgroup gets what the kernel has of cpu and memory, handed
// down from the top; a node with neither has no limits.
func TestCgroupsSetUp(t *testing.T) {
	mount := fakeCgroups(t, "cpuset cpu io memory pids")
	c, err := newCgroups(mount, "/nothing", "n1")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{mount, filepath.Join(mount, "nothing"), filepath.Join(mount, "nothing", "n1")} {
		if got := readCg(t, dir, "cgroup.subtree_control"); got != "+cpu +memory" {
			t.Errorf("%s: subtree_control %q", dir, got)
		}
	}
	if got := c.controllers(); !slices.Equal(got, []string{"cpu", "memory"}) {
		t.Errorf("controllers %v", got)
	}
	// Memory turned off on the kernel's command line: CPU alone.
	c, err = newCgroups(fakeCgroups(t, "cpuset cpu io pids"), "/a/b", "n1")
	if err != nil || !slices.Equal(c.controllers(), []string{"cpu"}) || c.base != "/a/b/n1" {
		t.Errorf("%+v, %v", c, err)
	}
	if _, err := newCgroups(fakeCgroups(t, "io pids"), "/nothing", "n1"); err == nil {
		t.Error("no cpu or memory: no error")
	}
	if _, err := newCgroups(t.TempDir(), "/nothing", "n1"); err == nil {
		t.Error("no cgroup v2: no error")
	}
	var none *cgroups
	if none.controllers() != nil {
		t.Error("nil cgroups have controllers")
	}
}

func TestCgroupLimits(t *testing.T) {
	c, err := newCgroups(fakeCgroups(t, "cpu memory"), "/nothing", "n1")
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct {
		name              string
		r                 *spec.Resources
		weight, cpu, mem  string
		swap, oomContains string
	}{
		{"none", nil, "100", "max 100000", "max", "max", "out of memory"},
		{"reserved", &spec.Resources{CPU: 250, Memory: 64}, "25", "max 100000", "67108864", "0", "64 MiB"},
		{"limited", &spec.Resources{CPU: 500, Memory: 64, Limit: &spec.Limit{CPU: 1500, Memory: 256}}, "50", "150000 100000", "268435456", "0", "256 MiB"},
		{"tiny", &spec.Resources{CPU: 1, Limit: &spec.Limit{CPU: 10}}, "1", "1000 100000", "max", "max", "out of memory"},
		// Past what 32 bits hold, as an int is on linux/arm.
		{"large", &spec.Resources{CPU: 1000, Memory: 1024, Limit: &spec.Limit{CPU: 32000, Memory: 4096}}, "100", "3200000 100000", "4294967296", "0", "4096 MiB"},
	} {
		g, err := c.instance(x.name, limitsOf(x.r))
		if err != nil {
			t.Fatal(err)
		}
		if got := []string{readCg(t, g.dir, "cpu.weight"), readCg(t, g.dir, "cpu.max"), readCg(t, g.dir, "memory.max"), readCg(t, g.dir, "memory.swap.max")}; !slices.Equal(got, []string{x.weight, x.cpu, x.mem, x.swap}) {
			t.Errorf("%s: %q", x.name, got)
		}
		if g.rel != "/nothing/n1/"+x.name || g.path("r") != "/nothing/n1/"+x.name+"/r" {
			t.Errorf("%s: %s %s", x.name, g.rel, g.path("r"))
		}
		if !strings.Contains(g.oomMessage(), x.oomContains) {
			t.Errorf("%s: %q", x.name, g.oomMessage())
		}
	}
	// Taken back by the next agent with other limits: all written again.
	g, _ := c.instance("limited", limitsOf(nil))
	if readCg(t, g.dir, "cpu.max") != "max 100000" || readCg(t, g.dir, "memory.max") != "max" || readCg(t, g.dir, "cpu.weight") != "100" {
		t.Errorf("not reset: %s", g.dir)
	}
	os.WriteFile(filepath.Join(g.dir, "memory.events"), []byte("low 0\nhigh 0\nmax 3\noom 2\noom_kill 2\noom_group_kill 0\n"), 0o644)
	if g.ooms() != 2 {
		t.Errorf("ooms %d", g.ooms())
	}
	var none *cgroup
	if none.ooms() != 0 {
		t.Error("nil cgroup has ooms")
	}
	none.close()
}

func TestCgroupStartupCheck(t *testing.T) {
	mount := fakeCgroups(t, "cpu memory")
	cfg := Config{Name: "n1", DataDir: t.TempDir(), CgroupMount: mount, Cgroup: "/nothing", RequireEmptyCgroup: true, Runtimes: []Runtime{ExecRuntime()}}
	// No API: failure must precede even the first heartbeat and watch.
	blocked := func(want string) {
		t.Helper()
		if err := New(cfg).Run(t.Context()); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("startup: %v, want %q", err, want)
		}
	}
	blocked("cgroup.events")
	dir := filepath.Join(mount, "nothing", "n1")
	for _, data := range []string{"", "frozen 0\n", "populated", "populated 0 extra", "populated unknown", "populated 0\npopulated 0", "populated 1\nfrozen 0"} {
		if err := cgwrite(dir, "cgroup.events", data); err != nil {
			t.Fatal(err)
		}
		blocked("populated")
	}
	cfg.CgroupMount = t.TempDir()
	blocked("unavailable")
	if err := cgwrite(dir, "cgroup.events", "frozen 0\npopulated 0\n"); err != nil {
		t.Fatal(err)
	}
	f := newFakeAPI()
	startAgentWith(t, f, func(c *Config) {
		c.CgroupMount, c.Cgroup, c.RequireEmptyCgroup = mount, "/nothing", true
	})
	waitFor(t, "heartbeat after empty cgroup", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.beats > 0
	})
}

func TestHandoffColdCgroup(t *testing.T) {
	for _, runtime := range []string{"exec", "containerd"} {
		t.Run(runtime, func(t *testing.T) {
			dir := t.TempDir()
			a := handoffAgent(t, dir, &Watch{})
			if runtime == "containerd" {
				a.cfg.Runtimes = []Runtime{fakeAttached(t, dir)}
			}
			root := filepath.Join(a.cg.mount, a.cg.base)
			kill := filepath.Join(root, "leftover", "cgroup.kill")
			handoffFile(t, kill, "untouched")
			for _, data := range []string{"populated 1\n", "populated unknown\n", "populated 0\n"} {
				// The ordinary file in leftover also simulates a failed
				// rmdir after an empty check. Never fall back to killing.
				handoffFile(t, filepath.Join(root, "cgroup.events"), data)
				if err := a.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "handoff: cold startup") {
					t.Fatal("expected refusal before heartbeat", err)
				}
				if got, err := os.ReadFile(kill); err != nil || string(got) != "untouched" {
					t.Fatal("swept an unknown process")
				}
			}
			if err := os.Remove(kill); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(root, "leftover", "leaf"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := a.cg.prepareHandoff(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(filepath.Join(root, "leftover")); !os.IsNotExist(err) {
				t.Fatal("stale group not removed")
			}
		})
	}
}

// A run an agent that crashed left in its cgroup is ended by the next.
func TestCgroupSweepEndsLeftovers(t *testing.T) {
	mount := fakeCgroups(t, "cpu memory")
	sleep := exec.Command("sleep", "60")
	if err := sleep.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() { sleep.Wait(); close(ended) }()
	t.Cleanup(func() { sleep.Process.Kill() })
	leaf := filepath.Join(mount, "nothing", "n1", "old-1", "nothing-old-1-main")
	os.MkdirAll(leaf, 0o755)
	os.WriteFile(filepath.Join(leaf, "cgroup.procs"), []byte(strconv.Itoa(sleep.Process.Pid)+"\n"), 0o644)
	startAgentWith(t, newFakeAPI(), func(c *Config) { c.Cgroup, c.CgroupMount = "/nothing", mount })
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the leftover still runs")
	}
}

// On a node with cgroups each instance is held to its resources, an
// exec run is in a cgroup of its own inside the instance's, and a run
// the kernel killed for memory says so.
func TestRunsHeldToLimits(t *testing.T) {
	mount := fakeCgroups(t, "cpuset cpu io memory pids")
	f := newFakeAPI()
	a, _ := startAgentWith(t, f, func(c *Config) { c.Cgroup, c.CgroupMount = "/nothing", mount })
	if got := a.heartbeat().Status.Limits; !slices.Equal(got, []string{"cpu", "memory"}) {
		t.Errorf("heartbeat limits %v", got)
	}
	node := filepath.Join(mount, "nothing", "n1")
	f.put(instance("lim-1", `
  run: {exec: "sh -c 'echo pid=$$'"}
  resources: {cpu: 250, memory: 64, limit: {cpu: 1500}}
`))
	f.put(instance("oom-1", `
  run: {exec: "sh -c 'echo oom_kill 1 > \"$EV\"; exit 137'", env: {EV: "`+filepath.Join(node, "oom-1", "memory.events")+`"}}
  resources: {memory: 64}
`))
	// One that lost a process and got over it still succeeds.
	f.put(instance("oom-2", `
  run: {exec: "sh -c 'echo oom_kill 1 > \"$EV\"; exit 0'", env: {EV: "`+filepath.Join(node, "oom-2", "memory.events")+`"}}
  resources: {memory: 64}
`))
	waitFor(t, "lim-1", func() bool { st := f.get("lim-1"); return st.Terminal() })
	waitFor(t, "oom-1", func() bool { st := f.get("oom-1"); return st.Terminal() })
	waitFor(t, "oom-2", func() bool { st := f.get("oom-2"); return st.Terminal() })
	if st := f.get("lim-1"); st.Phase != spec.PhaseSucceeded {
		t.Fatalf("lim-1: %+v", st)
	}
	dir := filepath.Join(node, "lim-1")
	if got := []string{readCg(t, dir, "cpu.weight"), readCg(t, dir, "cpu.max"), readCg(t, dir, "memory.max")}; !slices.Equal(got, []string{"25", "150000 100000", "67108864"}) {
		t.Errorf("lim-1 cgroup %q", got)
	}
	pid := strings.TrimSpace(strings.TrimPrefix(readLog(t, a, "lim-1", "main"), "pid="))
	if got := readCg(t, filepath.Join(dir, "nothing-lim-1-main"), "cgroup.procs"); got != pid {
		t.Errorf("the run's cgroup has %q, the run was %q", got, pid)
	}
	st := f.get("oom-1")
	if want := "exit 137, out of memory, past its limit of 64 MiB"; st.Phase != spec.PhaseFailed || st.Message != want || st.Tasks["main"].Message != "out of memory, past its limit of 64 MiB" {
		t.Errorf("oom-1: %+v", st)
	}
	if st := f.get("oom-2"); st.Phase != spec.PhaseSucceeded || st.Message != "" {
		t.Errorf("oom-2: %+v", st)
	}
}

// TestRealCgroups runs against the kernel's cgroups, as root on a Linux
// node with cgroup v2: NOTHING_CGROUP_TEST=/some/path to run it there.
func TestRealCgroups(t *testing.T) {
	parent := os.Getenv("NOTHING_CGROUP_TEST")
	if parent == "" || cgroupMount == "" {
		t.Skip("NOTHING_CGROUP_TEST isn't set")
	}
	f := newFakeAPI()
	a, _ := startAgentWith(t, f, func(c *Config) { c.Cgroup = parent })
	if a.cg == nil {
		t.Fatal("no cgroups")
	}
	t.Logf("limits on %v", a.cg.controllers())
	t.Cleanup(func() {
		// After the agent's: the node's cgroup, then the test's.
		os.Remove(filepath.Join(cgroupMount, a.cg.base))
		os.Remove(filepath.Join(cgroupMount, parent))
	})
	f.put(instance("where-1", `
  run: {exec: "sh -c 'cat /proc/self/cgroup; sleep 1 & wait'"}
  resources: {cpu: 100, memory: 64, limit: {cpu: 500}}
`))
	waitFor(t, "where-1", func() bool { st := f.get("where-1"); return st.Terminal() })
	if got, want := readLog(t, a, "where-1", "main"), a.cg.base+"/where-1/nothing-where-1-main\n"; !strings.HasSuffix(got, want) {
		t.Errorf("in %q, want %q", got, want)
	}
	if a.cg.memory {
		// tail keeps the line it's on: 256 MiB of zeros with no newline.
		f.put(instance("oom-1", `
  run: {exec: "sh -c 'head -c 268435456 /dev/zero | tail >/dev/null'"}
  resources: {memory: 32}
`))
		waitFor(t, "oom-1", func() bool { st := f.get("oom-1"); return st.Terminal() })
		if st := f.get("oom-1"); st.Phase != spec.PhaseFailed || !strings.Contains(st.Message, "out of memory, past its limit of 32 MiB") {
			t.Errorf("oom-1: %+v", st)
		}
	}
	waitFor(t, "the instances' cgroups to go", func() bool {
		entries, _ := os.ReadDir(filepath.Join(cgroupMount, a.cg.base))
		for _, e := range entries {
			if e.IsDir() {
				return false
			}
		}
		return true
	})
}

// containerd's runc makes the run's cgroup inside the instance's.
func TestContainerdInCgroup(t *testing.T) {
	ctr, ctrArgs := fakeCLI(t, "ctr")
	mount := fakeCgroups(t, "cpu memory")
	f := newFakeAPI()
	startAgentWith(t, f, func(c *Config) { c.Cgroup, c.CgroupMount = "/nothing", mount }, ExecRuntime(), Containerd(ctr, "k8s.io"))
	f.put(instance("c-1", `
  run: {image: nginx, runtime: containerd}
  resources: {memory: 32}
`))
	waitFor(t, "c-1", func() bool { st := f.get("c-1"); return st.Terminal() })
	b, _ := os.ReadFile(ctrArgs)
	if !strings.Contains(string(b), " --cgroup /nothing/n1/c-1/nothing-c-1-main docker.io/library/nginx:latest nothing-c-1-main\n") {
		t.Errorf("ctr calls:\n%s", b)
	}
	if got := readCg(t, filepath.Join(mount, "nothing", "n1", "c-1"), "memory.max"); got != "33554432" {
		t.Errorf("memory.max %q", got)
	}
}
