package node

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestTopCgroupCPU(t *testing.T) {
	g := &cgroup{dir: filepath.Join(t.TempDir(), "web"), rel: "/nothing/n1/web"}
	leaf := filepath.Join(g.dir, "nothing-web-main")
	mkdir := func() {
		t.Helper()
		if err := os.MkdirAll(leaf, 0755); err != nil {
			t.Fatal(err)
		}
	}
	write := func(stat string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(g.dir, "cpu.stat"), []byte(stat), 0644); err != nil {
			t.Fatal(err)
		}
	}
	mkdir()
	h := &handle{cmd: &exec.Cmd{Process: &os.Process{Pid: 10}}}
	r := &runner{name: "web", uid: 7, cg: g, tasks: map[string]*task{"main": {name: "main", rt: execRuntime{}, h: h}}}
	a := &Agent{runners: map[string]*runner{"web": r}}
	main := proc{pid: 10, cpu: 1, cgroup: "0::/nothing/n1/web/nothing-web-main\n"}
	read := func(procs ...proc) InstanceUsage {
		t.Helper()
		return attribute(a.running(), procs)[0]
	}
	if got := read(main); got.CgroupCPU != nil || got.CPU != 1 {
		t.Fatalf("missing cpu.stat: %+v", got)
	}
	for _, bad := range []string{"user_usec 12", "usage_usec", "usage_usec -1", "usage_usec 1 2", "usage_usec 1\nusage_usec 1"} {
		write(bad)
		if read(main).CgroupCPU != nil {
			t.Errorf("accepted %q", bad)
		}
	}
	write("user_usec 123\nusage_usec 10000000\nsystem_usec 45\n")
	before := time.Now()
	first := read(main, proc{pid: 11, ppid: 10, cpu: 8, cgroup: main.cgroup})
	c := first.CgroupCPU
	if first.CPU != 9 || first.Procs != 2 || c == nil || c.ID == "" || c.Time.Before(before) || c.UsageUsec == nil || *c.UsageUsec != 10000000 {
		t.Fatalf("first: %+v, counter %+v", first, c)
	}
	if first.CgroupMemory != nil {
		t.Fatal("missing memory.current reported")
	}
	for _, raw := range []string{"-1", "1 2", "max", "18446744073709551616", "0", "4294967296\n"} {
		if err := os.WriteFile(filepath.Join(g.dir, "memory.current"), []byte(raw), 0644); err != nil {
			t.Fatal(err)
		}
		got := read(main)
		want, ok := map[string]uint64{"0": 0, "4294967296\n": 1 << 32}[raw]
		if got.CgroupCPU == nil || (got.CgroupMemory != nil) != ok || ok && *got.CgroupMemory != want {
			t.Fatalf("memory.current %q: %+v", raw, got)
		}
	}
	// The worker exited. The process sum drops but cpu.stat keeps its work.
	write("usage_usec 12000001\n")
	second := read(main)
	d := second.CgroupCPU
	if second.CPU != 1 || d == nil || d.ID != c.ID || d.UsageUsec == nil || *d.UsageUsec != 12000001 {
		t.Fatalf("second: %+v, counter %+v", second, d)
	}
	for _, path := range []string{leaf, g.dir} {
		if err := os.Rename(path, path+".old"); err != nil {
			t.Fatal(err)
		}
		mkdir()
		write("usage_usec 14000000\n")
		next := read(main).CgroupCPU
		if next == nil || next.ID == d.ID {
			t.Fatalf("replacement %s: %+v -> %+v", path, d, next)
		}
		d = next
	}
	for _, cg := range []string{
		"",
		"1:cpu:/nothing/n1/web/nothing-web-main",
		"0::/other/nothing-web-main",
		main.cgroup + main.cgroup,
		"0::/nothing/n1/web/nothing-web-main/other",
	} {
		if got := read(main, proc{pid: 12, ppid: 10, cgroup: cg}); got.CgroupCPU != nil || got.CgroupMemory != nil || got.Procs != 2 {
			t.Errorf("ambiguous %q: %+v", cg, got)
		}
	}
	r.tasks["main"].rt = containerd{}
	if read(proc{pid: 20, cgroup: main.cgroup}).CgroupCPU == nil {
		t.Fatal("missing managed container counter")
	}
	r.tasks["side"] = &task{name: "side"} // no handle yet
	if read(main).CgroupCPU != nil {
		t.Fatal("sampled only the main run")
	}
	delete(r.tasks, "side")
	r.cg = nil
	if read(main).CgroupCPU != nil {
		t.Fatal("accepted an unmanaged group")
	}
}
