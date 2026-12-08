package main

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func topFixture(at time.Time, busy, total, webCPU, dbCPU float64) *topSnap {
	mk := func(name, nodeName, phase string, uid uint64) *spec.Instance {
		in := &spec.Instance{}
		in.Name, in.UID, in.Owner = name, uid, "Service/"+strings.SplitN(name, "-", 2)[0]
		in.Spec.Node, in.Spec.Desired = nodeName, spec.DesiredRun
		in.Status.Phase, in.Status.Ready = phase, phase == spec.PhaseRunning
		return in
	}
	n1 := &spec.Node{}
	n1.Name, n1.Status.Ready, n1.Status.Address = "n1", true, "10.0.0.1:4650"
	n2 := &spec.Node{}
	n2.Name, n2.Spec.Unschedulable = "n2", true
	return &topSnap{
		at: at, leader: "n1", peers: 3,
		nodes: []*spec.Node{n1, n2},
		instances: []*spec.Instance{
			mk("web-1", "n1", spec.PhaseRunning, 1),
			mk("db-1", "n1", spec.PhaseRunning, 2),
			mk("job-1", "n1", spec.PhaseSucceeded, 3),
			mk("web-2", "n2", spec.PhasePending, 4),
		},
		usage: map[string]server.TopNode{
			"n1": {Node: "n1", Usage: &node.Usage{Time: at, CPUs: 4, CPUBusy: busy, CPUTotal: total,
				Load: [3]float64{1.5, 1, 0.5}, MemTotal: 4 << 30, MemUsed: 1 << 30, Uptime: 90000, Procs: 120,
				Instances: []node.InstanceUsage{
					{Name: "web-1", UID: 1, CPU: webCPU, Memory: 50 << 20, Procs: 2},
					{Name: "db-1", UID: 2, CPU: dbCPU, Memory: 300 << 20, Procs: 1},
				}}},
			"n2": {Node: "n2", Error: "not ready"},
		},
	}
}

func TestRenderTop(t *testing.T) {
	t0 := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	prev := topFixture(t0, 100, 400, 10, 50)
	cur := topFixture(t0.Add(2*time.Second), 101, 408, 11, 50.5)

	lines := renderTop(cur, prev, &topOpts{sort: "cpu"}, nil)
	out := strings.Join(lines, "\n")
	for _, want := range []string{
		"nodes 1/2 ready", "● 2 running  ● 1 pending  ● 1 succeeded", "leader n1 of 3 servers",
		"● n1  ★", "█▌░", " 12.5%", "1.0G/4.0G", "load 1.50 1.00 0.50", "4 cpus", "up 1d1h", "120 procs", "2 instances",
		"● n2     not ready  1 instance  cordoned", "CPU%▼",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in\n%s", want, out)
		}
	}
	if strings.Contains(out, "job-1") || strings.Contains(out, "\x1b") {
		t.Errorf("finished instance or color shown:\n%s", out)
	}
	// web-1 used 1s of CPU in 2s, db-1 0.5s: web first by CPU.
	web, db := strings.Index(out, "web-1"), strings.Index(out, "db-1")
	if web < 0 || db < 0 || web > db {
		t.Fatalf("sort by cpu:\n%s", out)
	}
	for _, l := range lines {
		f := strings.Fields(l)
		switch {
		case len(f) > 0 && f[0] == "web-1":
			if f[3] != "●" || f[5] != "✓" || f[6] != "50.0" || f[7] != "50M" || f[8] != "2" {
				t.Errorf("web-1: %q", l)
			}
		case len(f) > 0 && f[0] == "web-2":
			if f[5] != "✗" || f[6] != "-" || f[7] != "-" {
				t.Errorf("web-2 has no usage: %q", l)
			}
		}
	}
	if out := strings.Join(renderTop(cur, prev, &topOpts{sort: "mem", all: true}, nil), "\n"); strings.Index(out, "db-1") > strings.Index(out, "web-1") || !strings.Contains(out, "job-1") {
		t.Errorf("by memory, all:\n%s", out)
	}

	// No earlier sample: no CPU yet.
	first := strings.Join(renderTop(cur, nil, &topOpts{sort: "cpu"}, nil), "\n")
	if !strings.Contains(first, strings.Repeat("░", 20)+"      -") || strings.Contains(first, "50.0") {
		t.Errorf("first screen:\n%s", first)
	}

	// A small screen: lines fit its width, the list its height, and the
	// keys sit at the bottom.
	small := renderTop(cur, prev, &topOpts{sort: "name", color: true, keys: true, width: 60, height: 8}, nil)
	if len(small) != 8 || !strings.Contains(small[7], "quit") || !strings.Contains(strings.Join(small, "\n"), "more") {
		t.Fatalf("%d lines:\n%s", len(small), strings.Join(small, "\n"))
	}
	for _, l := range small {
		if n := visible(l); n > 60 {
			t.Errorf("%d wide: %q", n, l)
		}
	}
}

// The keys scroll the instances as nothing ui's do, and the list stays
// in bounds.
func TestTopScroll(t *testing.T) {
	t0 := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	prev := topFixture(t0, 100, 400, 10, 50)
	cur := topFixture(t0.Add(2*time.Second), 101, 408, 11, 50.5)
	// Ten lines: six above the list, the "more" line and the keys
	// leave two rows for four instances.
	o := &topOpts{sort: "name", all: true, keys: true, height: 10}
	shows := func(want ...string) {
		t.Helper()
		out := strings.Join(renderTop(cur, prev, o, nil), "\n")
		var got []string
		for _, n := range []string{"db-1", "job-1", "web-1", "web-2"} {
			if strings.Contains(out, n) {
				got = append(got, n)
			}
		}
		if strings.Join(got, " ") != strings.Join(want[:len(want)-1], " ") || !strings.Contains(out, want[len(want)-1]) {
			t.Fatalf("scroll %d: want %q in\n%s", o.scroll, want, out)
		}
	}
	press := func(keys string) {
		for _, k := range decodeKeys([]byte(keys)) {
			if a := o.key(k); a != topDraw {
				t.Fatalf("%q: %d", k, a)
			}
		}
	}
	shows("db-1", "job-1", "… 2 more")
	if o.page != 2 || o.last != 2 {
		t.Fatalf("page %d, last %d", o.page, o.last)
	}
	press("j")
	shows("job-1", "web-1", "… 1 above, 1 more")
	press("jjj") // past the end stays at the end
	shows("web-1", "web-2", "… 2 above")
	press("\x1b[A") // up
	shows("job-1", "web-1", "1 above")
	press("g\x1b[6~") // top, then a page down
	shows("web-1", "web-2", "2 above")
	press("m") // a new sort starts at the top
	if o.scroll != 0 || o.sort != "mem" {
		t.Errorf("after m: scroll %d, sort %s", o.scroll, o.sort)
	}
	press("G")
	if o.scroll != 2 {
		t.Errorf("G: scroll %d", o.scroll)
	}
	for k, want := range map[string]int{"q": topQuit, " ": topRefresh, "x": topIgnore, "esc": topIgnore} {
		if got := o.key(k); got != want {
			t.Errorf("%q: %d, want %d", k, got, want)
		}
	}
}

// visible counts what a terminal shows of s.
func visible(s string) int {
	n := 0
	for i := 0; i < len(s); {
		if s[i] == 0x1b {
			j := i + 2
			for j < len(s) && (s[j] < '@' || s[j] > '~') {
				j++
			}
			i = j + 1
			continue
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		n++
		i += size
	}
	return n
}

func TestMeterSparkAndClip(t *testing.T) {
	for _, c := range []struct {
		frac float64
		w    int
		want string
	}{
		{0.5, 4, "██░░"},
		{0.3, 4, "█▎░░"}, // 9.6 eighths: 10
		{-1, 3, "░░░"},
		{2, 3, "███"},
	} {
		if got := meter(c.frac, c.w, false); got != c.want {
			t.Errorf("meter(%v, %d) = %q, want %q", c.frac, c.w, got, c.want)
		}
	}
	// In color, a full meter runs green to red, its width the same.
	colored := meter(1, 10, true)
	if visible(colored) != 10 || !strings.Contains(colored, ansiGreen) || !strings.Contains(colored, ansiRed) {
		t.Errorf("%q", colored)
	}
	if got := spark([]float64{0, 0.5, -1, 1, 1}, 6, false); got != " ▁▅ ██" {
		t.Errorf("%q", got)
	}
	if got := spark([]float64{0, 0, 0.2}, 2, false); got != "▁▂" {
		t.Errorf("%q", got)
	}
	if got := clip("ab\x1b[31mcdef\x1b[0m", 4, true); got != "ab\x1b[31mcd"+ansiReset {
		t.Errorf("%q", got)
	}
	if got := clip("héllo", 0, false); got != "héllo" {
		t.Errorf("%q", got)
	}
	if human(1536) != "2K" || human(300<<20) != "300M" || human(3<<29) != "1.5G" {
		t.Error(human(1536), human(300<<20), human(3<<29))
	}
}
