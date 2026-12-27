package node

import (
	"os"
	"runtime"
	"testing"
)

func TestOfferedCapacity(t *testing.T) {
	for _, cfg := range []Config{{}, {CPU: 125}, {Memory: 64}} {
		a := New(cfg)
		cpu, mem := cfg.CPU, cfg.Memory
		if cpu == 0 {
			cpu = runtime.NumCPU() * 1000
		}
		if mem == 0 {
			mem = int(hostMemory() >> 20)
		}
		if a.cfg.CPU != cpu || a.cfg.Memory != mem || (runtime.GOOS == "linux" || runtime.GOOS == "darwin") && mem <= 0 {
			t.Fatalf("offered %d/%d want %d/%d", a.cfg.CPU, a.cfg.Memory, cpu, mem)
		}
	}
}

func TestParsePidStat(t *testing.T) {
	// The command holds a space and a parenthesis.
	line := "4242 (my (odd) cmd) S 1 4242 4242 0 -1 4194560 100 0 0 0 250 50 0 0 20 0 3 0 12345 1000000 300 18446744073709551615"
	p, ok := parsePidStat(4242, line, 4096)
	if !ok || p.pid != 4242 || p.ppid != 1 || p.pgid != 4242 || p.cpu != 3 || p.rss != 300*4096 {
		t.Fatalf("%+v %v", p, ok)
	}
	if _, ok := parsePidStat(1, "1 (init) S 0", 4096); ok {
		t.Fatal("short stat parsed")
	}
}

func TestParseHost(t *testing.T) {
	busy, total := parseCPUStat("cpu  100 20 80 700 100 0 0 0 0 0\ncpu0 1 2 3 4 5 6 7 8 9 10\n")
	if busy != 2 || total != 10 {
		t.Fatalf("cpu %v %v", busy, total)
	}
	tot, used := parseMeminfo("MemTotal:        4000000 kB\nMemFree:  100 kB\nMemAvailable:    3000000 kB\n")
	if tot != 4000000<<10 || used != 1000000<<10 {
		t.Fatalf("mem %v %v", tot, used)
	}
	if l := parseLoad("0.52 0.40 0.33 2/345 6789\n"); l != [3]float64{0.52, 0.40, 0.33} {
		t.Fatalf("load %v", l)
	}
	vm := `Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                               10.
Pages active:                            100.
Pages inactive:                           50.
Pages wired down:                         20.
Pages occupied by compressor:              5.
`
	if got := parseVMStat(vm); got != 125*16384 {
		t.Fatalf("vm_stat %d", got)
	}
}

func TestParsePS(t *testing.T) {
	out := `    1     0     1  12000   1:02.50   0.5
  300     1   300   2048   0:00.01  10,0
  301   300   300   1024 1-02:03:04   1.0
  bad
`
	procs, pct := parsePS(out)
	if len(procs) != 3 || pct != 11.5 {
		t.Fatalf("%+v %v", procs, pct)
	}
	if p := procs[0]; p.pid != 1 || p.rss != 12000<<10 || p.cpu != 62.5 {
		t.Fatalf("%+v", p)
	}
	if p := procs[2]; p.ppid != 300 || p.pgid != 300 || p.cpu != 86400+2*3600+3*60+4 {
		t.Fatalf("%+v", p)
	}
}

func TestInCgroup(t *testing.T) {
	for cg, want := range map[string]bool{
		"0::/k8s.io/nothing-web-1-main\n":                               true,
		"0::/k8s.io/nothing-web-1-main-2\n":                             false,
		"12:memory:/k8s.io/nothing-web-1-main\n":                        true,
		"0::/system.slice/cri-containerd-nothing-web-1-main.scope\n":    true,
		"0::/kubepods.slice/k8s.io:cri-containerd:nothing-web-1-main\n": true,

		"0::/user.slice\n": false,
		"":                 false,
	} {
		if got := inCgroup(cg, "nothing-web-1-main"); got != want {
			t.Errorf("%q: %v", cg, got)
		}
	}
}

func TestAttribute(t *testing.T) {
	procs := []proc{
		{pid: 1, cpu: 100, rss: 1 << 30},
		{pid: 10, ppid: 1, pgid: 10, cpu: 1, rss: 100},   // exec run of a
		{pid: 11, ppid: 10, pgid: 10, cpu: 2, rss: 200},  // its child
		{pid: 12, ppid: 1, pgid: 10, cpu: 4, rss: 400},   // reparented, same group
		{pid: 13, ppid: 11, pgid: 13, cpu: 8, rss: 800},  // grandchild, its own group
		{pid: 20, ppid: 1, pgid: 20, cpu: 16, rss: 1600}, // ctr for b: not counted
		{pid: 30, ppid: 2, pgid: 30, cpu: 32, rss: 3200, cgroup: "0::/k8s.io/nothing-b-main\n"},
		{pid: 31, ppid: 30, pgid: 30, cpu: 64, rss: 6400, cgroup: "0::/k8s.io/nothing-b-main\n"},
		// a's daemon, its own group under init, in a's cgroup
		{pid: 40, ppid: 1, pgid: 40, cpu: 128, rss: 12800, cgroup: "0::/nothing/n1/a/nothing-a-main\n"},
	}
	runs := []runProc{
		{instance: "b", uid: 2, pid: 20, id: "nothing-b-main"},
		{instance: "a", uid: 1, pid: 10, id: "nothing-a-main", exec: true},
		{instance: "a", uid: 1, pid: 11, id: "nothing-a-side", exec: true}, // overlaps: counted once
		{instance: "c", uid: 3},
	}
	got := attribute(runs, procs)
	want := []InstanceUsage{
		{Name: "a", UID: 1, CPU: 143, Memory: 14300, Procs: 5},
		{Name: "b", UID: 2, CPU: 96, Memory: 9600, Procs: 2},
		{Name: "c", UID: 3},
	}
	if len(got) != len(want) {
		t.Fatalf("%+v", got)
	}
	for k := range want {
		if got[k] != want[k] {
			t.Errorf("%d: %+v, want %+v", k, got[k], want[k])
		}
	}
}

// The node's own process table has this test in it.
func TestProcessesSeeUs(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("no process table here")
	}
	procs, _ := processes()
	if len(procs) == 0 && runtime.GOOS == "darwin" {
		t.Skip("ps isn't allowed here (a sandbox)")
	}
	for _, p := range procs {
		if p.pid == os.Getpid() {
			if p.rss == 0 || p.ppid != os.Getppid() {
				t.Fatalf("%+v", p)
			}
			u := &Usage{}
			host(u)
			if u.MemTotal == 0 || u.Uptime <= 0 {
				t.Fatalf("host: %+v", u)
			}
			return
		}
	}
	t.Fatalf("pid %d not among %d processes", os.Getpid(), len(procs))
}
