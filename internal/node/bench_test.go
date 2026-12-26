package node

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/spec"
)

// benchLog writes a log of about size bytes, in lines of about 120.
func benchLog(b *testing.B, size int) string {
	b.Helper()
	var buf bytes.Buffer
	for i := 0; buf.Len() < size; i++ {
		fmt.Fprintf(&buf, "2026-03-01T12:00:00Z level=info msg=\"request served\" n=%08d path=/api/v1/things status=200 took=1.234ms bytes=5678\n", i)
	}
	path := filepath.Join(b.TempDir(), "main.log")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		b.Fatal(err)
	}
	return path
}

// The last lines of a full log: `logs -n` with a small and a large n.
func BenchmarkLastLines(b *testing.B) {
	l := testLog(b, benchLog(b, 10<<20))
	for _, n := range []int{100, 10000, 1 << 30} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, got, _, err := lastLines(l.f, n); err != nil || got == 0 {
					b.Fatal(got, err)
				}
			}
		})
	}
}

// benchWatch is what a watch brings an agent: 10 nodes and services of
// three instances each, none of them this node's.
func benchWatch(services int) []*spec.Object {
	var out []*spec.Object
	for i := range 10 {
		out = append(out, (&spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: fmt.Sprintf("node%d", i), UID: uint64(i + 1), Version: uint64(i + 1)},
			Status: spec.NodeStatus{Address: fmt.Sprintf("10.0.0.%d:4647", i+1), IP: fmt.Sprintf("10.0.0.%d", i+1), OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}, Ready: true}}).Object())
	}
	for i := range services {
		for j := range 3 {
			in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: fmt.Sprintf("svc%d-%05d", i, j), Owner: fmt.Sprintf("Service/svc%d", i),
				UID: uint64(100 + i*3 + j), Version: uint64(100 + i*3 + j), Labels: map[string]string{"service": fmt.Sprintf("svc%d", i)}},
				Spec: spec.InstanceSpec{Node: fmt.Sprintf("node%d", (i+j)%10), Generation: 1, Desired: spec.DesiredRun, Restart: spec.RestartAlways,
					Ports: map[string]int{"http": 20000 + i*3 + j, "metrics": 25000 + i*3 + j}},
				Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}}
			in.Spec.Template.Run.Exec = "local/web -listen :${port.http}"
			in.Spec.Template.Ports = []spec.Port{{Name: "http"}, {Name: "metrics"}}
			in.Spec.Template.Env = map[string]string{"MODE": "production", "DATABASE_URL": "${secret.db.url}"}
			out = append(out, in.Object())
		}
	}
	return out
}

// An agent taking in a watch where one instance changed, as it does after
// every change anywhere in the cluster.
func BenchmarkSync(b *testing.B) {
	objs := benchWatch(100)
	a := New(Config{Name: "elsewhere", DataDir: b.TempDir(), Zone: dns.New("", 0), Logf: func(string, ...any) {}})
	if err := os.MkdirAll(filepath.Join(a.cfg.DataDir, "instances"), 0o711); err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	version := uint64(1000)
	b.ReportAllocs()
	for b.Loop() {
		// The server sends new objects each time; one of them is news.
		next := make([]*spec.Object, len(objs))
		copy(next, objs)
		version++
		c := *objs[20]
		c.Version = version
		next[20] = &c
		a.sync(ctx, next)
	}
}

// A node's process table shared out among its instances, as for every
// `nothing top` refresh: 400 processes, 20 exec runs and 20 containers.
func BenchmarkAttribute(b *testing.B) {
	runs, procs := benchTop(1)
	b.ReportAllocs()
	for b.Loop() {
		if got := attribute(runs, procs); len(got) != 40 {
			b.Fatal(len(got))
		}
	}
}

func benchTop(seed int64) ([]runProc, []proc) {
	rng := rand.New(rand.NewSource(seed))
	var procs []proc
	var runs []runProc
	for pid := 1; pid <= 200; pid++ { // the system's own
		procs = append(procs, proc{pid: pid, ppid: rng.Intn(pid), pgid: 1 + rng.Intn(pid), cpu: rng.Float64() * 100, rss: uint64(rng.Intn(1 << 28)),
			cgroup: fmt.Sprintf("0::/system.slice/unit%d.service\n", rng.Intn(40))})
	}
	pid := 1000
	for i := range 20 {
		lead := pid
		runs = append(runs, runProc{instance: fmt.Sprintf("exec%d", i), uid: uint64(i + 1), pid: lead, id: fmt.Sprintf("nothing-exec%d-main", i), exec: true})
		for k := range 1 + rng.Intn(8) {
			parent, group := 1, lead
			if k > 0 {
				parent = lead + rng.Intn(k)
				if rng.Intn(4) == 0 {
					group = pid
				}
				if rng.Intn(6) == 0 {
					parent = 1 // reparented
				}
			}
			procs = append(procs, proc{pid: pid, ppid: parent, pgid: group, cpu: rng.Float64() * 100, rss: uint64(rng.Intn(1 << 28)), cgroup: "0::/system.slice/nothing.service\n"})
			pid++
		}
	}
	for i := range 20 {
		id := fmt.Sprintf("nothing-ctr%d-main", i)
		cg := []string{"0::/nothing/" + id + "\n", "0::/system.slice/run-" + id + ".scope\n", "12:memory:/x/default:" + id + "\n11:cpu:/x/default:" + id + "\n", "0::/nothing/" + id + "/inner\n"}[rng.Intn(4)]
		runs = append(runs, runProc{instance: fmt.Sprintf("ctr%d", i), uid: uint64(100 + i), pid: pid, id: id})
		procs = append(procs, proc{pid: pid, ppid: 1, pgid: pid, cpu: 1}) // the runtime's client: not counted
		pid++
		for range 1 + rng.Intn(8) {
			procs = append(procs, proc{pid: pid, ppid: 2, pgid: pid, cpu: rng.Float64() * 100, rss: uint64(rng.Intn(1 << 28)), cgroup: cg})
			pid++
		}
		if rng.Intn(3) == 0 { // a second run of the same instance
			runs = append(runs, runProc{instance: fmt.Sprintf("ctr%d", i), uid: uint64(100 + i), pid: pid, id: fmt.Sprintf("nothing-ctr%d-side", i)})
			procs = append(procs, proc{pid: pid + 1, ppid: 2, pgid: pid + 1, cpu: 3, rss: 4096, cgroup: fmt.Sprintf("0::/nothing/nothing-ctr%d-side\n", i)})
			pid += 2
		}
	}
	rng.Shuffle(len(procs), func(i, j int) { procs[i], procs[j] = procs[j], procs[i] })
	rng.Shuffle(len(runs), func(i, j int) { runs[i], runs[j] = runs[j], runs[i] })
	return runs, procs
}
