package ctrl

import (
	"fmt"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// benchSim is a settled cluster: 10 nodes, services of 3 replicas each,
// and one service on every node.
func benchSim(b testing.TB, services int) *sim {
	b.Helper()
	names := make([]string, 10)
	for i := range names {
		names[i] = fmt.Sprintf("node%d", i)
	}
	s := newSim(b, names...)
	for i := range services {
		s.apply(fmt.Sprintf("kind: Service\nname: svc%d\nspec:\n  replicas: 3\n  run: {exec: \"local/web-%d -listen :${port.http}\"}\n  ports: [http, metrics]\n  env: {MODE: production, DATABASE_URL: \"${secret.web.databaseURL}\"}\n  ready: {http: /healthz, port: http}\n  placement: {spread: node}\n  resources: {cpu: 250, memory: 128}\n", i, i))
	}
	s.apply("kind: Service\nname: exporter\nspec:\n  every: true\n  run: {exec: exporter}\n")
	for range 4 {
		s.tick(time.Second)
	}
	return s
}

// One pass of the controllers over a cluster at rest, from the store: what
// a leader does every tick.
func BenchmarkTick(b *testing.B) {
	for _, services := range []int{10, 100} {
		b.Run(fmt.Sprintf("services=%d", services), func(b *testing.B) {
			s := benchSim(b, services)
			var c Cache
			b.ReportAllocs()
			for b.Loop() {
				v, errs := c.Load(s.st)
				if len(errs) > 0 {
					b.Fatal(errs)
				}
				v.Now, v.Seen = s.now, s.seen
				if ops := Run(v); len(ops) > 0 {
					b.Fatalf("%d ops at rest", len(ops))
				}
			}
		})
	}
}

// A pass at rest over services that were scaled since their instances
// started: the instances are of an older generation with the same template.
func BenchmarkTickScaled(b *testing.B) {
	s := benchSim(b, 100)
	for i := range 100 {
		s.apply(fmt.Sprintf("kind: Service\nname: svc%d\nspec:\n  replicas: 4\n  run: {exec: \"local/web-%d -listen :${port.http}\"}\n  ports: [http, metrics]\n  env: {MODE: production, DATABASE_URL: \"${secret.web.databaseURL}\"}\n  ready: {http: /healthz, port: http}\n  placement: {spread: node}\n  resources: {cpu: 250, memory: 128}\n", i, i))
	}
	for range 6 {
		s.tick(time.Second)
	}
	var c Cache
	b.ReportAllocs()
	for b.Loop() {
		v, errs := c.Load(s.st)
		if len(errs) > 0 {
			b.Fatal(errs)
		}
		v.Now, v.Seen = s.now, s.seen
		if ops := Run(v); len(ops) > 0 {
			b.Fatalf("%d ops at rest", len(ops))
		}
	}
}

// A server's first pass, or its first as the leader after a snapshot:
// everything is decoded.
func BenchmarkLoad(b *testing.B) {
	s := benchSim(b, 100)
	b.ReportAllocs()
	for b.Loop() {
		Load(s.st)
	}
}

// The controllers alone, over a view already decoded.
func BenchmarkRun(b *testing.B) {
	s := benchSim(b, 100)
	v, _ := Load(s.st)
	v.Now, v.Seen = s.now, s.seen
	b.ReportAllocs()
	for b.Loop() {
		if ops := Run(v); len(ops) > 0 {
			b.Fatalf("%d ops at rest", len(ops))
		}
	}
}

// A rollout in flight: every tick writes.
func BenchmarkRollout(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		s := benchSim(b, 20)
		for i := range 20 {
			s.apply(fmt.Sprintf("kind: Service\nname: svc%d\nspec:\n  replicas: 3\n  run: {exec: \"local/web-next\"}\n  ports: [http, metrics]\n  placement: {spread: node}\n", i))
		}
		b.StartTimer()
		for range 8 {
			s.tick(time.Second)
		}
	}
}

// A pass with schedules between their runs: 20 of them in a time zone,
// each with the finished jobs it keeps.
func BenchmarkTickSchedules(b *testing.B) {
	s := benchSim(b, 10)
	for i := range 20 {
		s.apply(fmt.Sprintf("kind: Schedule\nname: sched%d\nspec:\n  cron: \"*/5 * * * *\"\n  zone: America/Los_Angeles\n  job: {run: {exec: backup}}\n", i))
	}
	for range 5 * 60 {
		s.tick(5 * time.Second)
	}
	for range 6 { // the last runs finish
		s.tick(time.Second)
	}
	if jobs, _ := s.st.List(spec.KindJob, nil); len(jobs) < 40 {
		b.Fatalf("%d jobs", len(jobs))
	}
	var c Cache
	b.ReportAllocs()
	for b.Loop() {
		v, errs := c.Load(s.st)
		if len(errs) > 0 {
			b.Fatal(errs)
		}
		v.Now, v.Seen = s.now, s.seen
		if ops := Run(v); len(ops) > 0 {
			b.Fatalf("%d ops at rest: %s %s", len(ops), ops[0].Object.Ref(), ops[0].Object.Status)
		}
	}
}

// A pass with a thousand finished runs of ten workflows kept, three jobs
// each: what they cost a tick at rest.
func BenchmarkTickFinishedRuns(b *testing.B) {
	s := benchSim(b, 10)
	for i := range 10 {
		s.apply(fmt.Sprintf("kind: Workflow\nname: wf%d\nspec:\n  keep: 100\n  concurrency: allow\n  jobs:\n    a: {run: {exec: a}}\n    b: {needs: [a], run: {exec: b}}\n    c: {needs: [b], run: {exec: c}}\n", i))
	}
	for range 100 {
		for i := range 10 {
			if _, err := s.startRun(fmt.Sprintf("wf%d", i), nil); err != nil {
				b.Fatal(err)
			}
		}
		for range 5 {
			s.tick(time.Second)
		}
	}
	for range 10 {
		s.tick(time.Second)
	}
	if runs, _ := s.st.List(spec.KindRun, nil); len(runs) != 1000 {
		b.Fatalf("%d runs", len(runs))
	}
	var c Cache
	b.ReportAllocs()
	for b.Loop() {
		v, errs := c.Load(s.st)
		if len(errs) > 0 {
			b.Fatal(errs)
		}
		v.Now, v.Seen = s.now, s.seen
		if ops := Run(v); len(ops) > 0 {
			b.Fatalf("%d ops at rest: %s", len(ops), ops[0].Object.Ref())
		}
	}
}

// A node picked for one more instance, as for every start in a rollout
// and every pass of a service that has nowhere to go.
func BenchmarkPlace(b *testing.B) {
	s := benchSim(b, 100)
	v, _ := Load(s.st)
	v.Now, v.Seen = s.now, s.seen
	v.defaults()
	t := &v.Services["svc7"].Spec.Template
	b.ReportAllocs()
	for b.Loop() {
		if node, _, why := v.place("Service/new", t); node == "" {
			b.Fatal(why)
		}
	}
}
