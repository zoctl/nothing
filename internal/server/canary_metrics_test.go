package server

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestCanaryMetricWindow(t *testing.T) {
	const observe = 10 * time.Second
	for _, tc := range []struct {
		name, want string
		failed     bool
	}{
		{"boundary", "", false},
		{"errors", "canary HTTP error budget exceeded", true},
		{"p99", "canary HTTP p99 exceeded", true},
		{"quiet", "waiting for minimum canary requests", false},
		{"missing", waitingReports, false}, {"stale", waitingReports, false},
		{"duplicate", waitingReports, false}, {"backwards", waitingReports, false},
		{"invalid", waitingReports, false}, {"drain", waitingReports, false},
		{"old version", waitingReports, false}, {"window", waitingReports, false},
		{"elapsed", "observing canary traffic", false},
		{"restart", "observing canary traffic", false},
		{"gap", "observing canary traffic", false},
		{"version", "observing canary traffic", false},
		{"short", "observing canary traffic", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s Server
			start := time.Now()
			v := &ctrl.View{TTL: 15 * time.Second, LeaderSince: start.Add(-time.Minute), Nodes: map[string]*spec.Node{}}
			r := &spec.Route{Meta: spec.Meta{Name: "split", Generation: 1}, Status: spec.RouteStatus{Phase: "measuring", Generation: 1, MetricTerm: 1, Since: start, Backends: "canary", PrimaryBackends: "primary", Weight: 5}}
			r.Spec.CanaryMetrics = &spec.CanaryMetrics{Ingress: []string{"a", "b"}, MinRequests: 100, MaxErrorPercent: 1}
			p := spec.CanaryReport{Window: spec.CanaryWindow(r), Stream: "1234567890abcdef", Elapsed: time.Second, Requests: 10, Errors: 10, Slow: 10}
			for _, name := range r.Spec.CanaryMetrics.Ingress {
				v.Nodes[name] = &spec.Node{Meta: spec.Meta{Version: 1}, Status: spec.NodeStatus{Ready: true}}
				s.traffic.record(name, 1, start, v.TTL, []spec.CanaryReport{p})
			}
			v.Now = start
			if reason, failed := s.checkTraffic(v, r, observe, true); failed || reason != "observing canary traffic" {
				t.Fatal(reason, failed)
			}
			end := start.Add(observe)
			p.Elapsed += observe
			p.Requests += 50
			s.traffic.record("a", 1, end, v.TTL, []spec.CanaryReport{p})
			p.Errors++
			p.Slow++
			n := v.Nodes["b"]
			switch tc.name {
			case "errors":
				p.Errors++
			case "p99":
				p.Slow++
			case "quiet":
				p.Requests--
			case "backwards":
				p.Requests, p.Errors, p.Slow = 9, 0, 0
			case "invalid":
				p.Errors = p.Requests + 1
			case "drain":
				n.Spec.Drain = true
			case "window":
				p.Window = strings.Repeat("0", 64)
			case "elapsed":
				p.Elapsed--
			case "restart":
				p.Stream += "new"
			case "short":
				end = end.Add(-1)
			case "gap":
				end = start.Add(v.TTL + 1)
			case "version":
				n.Version++
			}
			reports := []spec.CanaryReport{p}
			switch tc.name {
			case "missing":
				reports = nil
			case "duplicate":
				reports = append(reports, p)
			}
			s.traffic.record("b", n.Version, end, v.TTL, reports)
			if tc.name == "old version" {
				n.Version++
			}
			if tc.name == "stale" {
				end = end.Add(v.TTL + 1)
			}
			v.Now = end
			old := *r
			old.Status.MetricTerm++
			if reason, _ := s.checkTraffic(v, &old, observe, false); reason != waitingReports {
				t.Fatal(reason)
			}
			if reason, failed := s.checkTraffic(v, r, observe, true); reason != tc.want || failed != tc.failed {
				t.Fatalf("got %q failed=%t", reason, failed)
			}
		})
	}
}

func TestCanaryDeadline(t *testing.T) {
	for _, trial := range []string{"late approval", "quiet cutover", "late promotion", "promoted"} {
		t.Run(trial, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testCanaryDeadline(t, trial) })
		})
	}
}

func testCanaryDeadline(t *testing.T, trial string) {
	prefix, _, _ := strings.Cut(stagedRoute, "  canarySteps:")
	route := prefix + "  canarySteps: [{weight: 100, manual: true, observe: 1s}]\n"
	deadline := time.Now().UTC().Add(10 * time.Second)
	s, write := measuredServer(t, route, ", progressDeadline: 10s")
	term := uint64(1)
	var r *spec.Route
	plan := func(approve int) *store.Batch {
		t.Helper()
		v, errs := ctrl.Load(s.store)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		v.Now, v.TTL, v.LeaderTerm = time.Now().UTC(), time.Minute, term
		v.Seen = map[string]time.Time{"edge": v.Now}
		r = v.Routes["split"]
		if r.Status.Deadline != deadline {
			t.Fatalf("deadline changed: %+v", r.Status)
		}
		return s.canaryBatch(v, r, approve)
	}
	commit := func(approve int) {
		t.Helper()
		b := plan(approve)
		if b == nil || b.BeforeAppend() != nil {
			t.Fatalf("no change: %+v", r.Status)
		}
		write(b.Ops...)
	}
	report := func(count uint64) {
		t.Helper()
		if plan(0) != nil || r.Status.Phase != "timed" {
			t.Fatal(r.Status)
		}
		p := spec.CanaryReport{Window: spec.CanaryWindow(r), Stream: "1234567890abcdef", Elapsed: time.Duration(count+1) * time.Second, Requests: count}
		s.traffic.record("edge", s.store.Get(spec.KindNode, "edge").Version, time.Now().UTC(), time.Minute, []spec.CanaryReport{p})
	}
	late := func(approve int) {
		t.Helper()
		b := plan(approve)
		if b == nil || b.BeforeAppend() != nil {
			t.Fatalf("expected valid decision: %+v", r.Status)
		}
		time.Sleep(time.Until(deadline))
		if !errors.Is(b.BeforeAppend(), errTrafficChanged) {
			t.Fatal("decision survived deadline")
		}
	}
	commit(0) // preflight
	report(0)
	commit(0) // offer approval
	if trial == "late approval" {
		late(100)
		if plan(100) != nil {
			t.Fatal("approved an expired offer")
		}
	} else {
		commit(100)
		commit(0) // begin cutover window
		time.Sleep(time.Second)
		term++
		commit(0) // new leader, same deadline
		if r.Status.Weight != 100 || r.Status.Phase != "timed" {
			t.Fatal(r.Status)
		}
		if trial == "quiet cutover" {
			time.Sleep(time.Until(deadline))
			v := &ctrl.View{Now: deadline, LeaderTerm: term}
			p := canarySample{revision: r.Status.Primary}
			c := canarySample{revision: r.Status.Canary, ready: true, backends: r.Status.Backends}
			if held := s.advanceCanary(v, r, p, c, true); held.Weight != 100 || held.Reason != "primary Service not ready" {
				t.Fatal(held)
			}
			b := plan(0)
			if b == nil || b.BeforeAppend() != nil {
				t.Fatal("missing deadline rollback")
			}
			time.Sleep(time.Minute + time.Second)
			if !errors.Is(b.BeforeAppend(), store.ErrConflict) {
				t.Fatal("returned traffic to stale primary")
			}
		} else {
			report(0)
			commit(0) // baseline
			time.Sleep(time.Second)
			report(1)
			if trial == "promoted" {
				commit(0)
				time.Sleep(time.Until(deadline))
				if plan(0) != nil || r.Status.Phase != "promoted" {
					t.Fatal(r.Status)
				}
				return
			}
			late(0)
		}
	}
	commit(0)
	if plan(0) != nil || r.Status.Phase != "rolledBack" || r.Status.Weight != 0 || r.Status.Awaiting != 0 || r.Status.Reason != deadlineExceeded {
		t.Fatal(r.Status)
	}
}

func TestCanaryMetricsBeforeAppend(t *testing.T) {
	t.Run("increase", func(t *testing.T) { testMetricsBeforeAppend(t, stagedRoute, 5) })
	t.Run("cutover", func(t *testing.T) {
		prefix, _, _ := strings.Cut(stagedRoute, "  canarySteps:")
		testMetricsBeforeAppend(t, prefix+"  canarySteps: [{weight: 100, observe: 1s}]\n", 100)
	})
}

func measuredServer(t *testing.T, route, limits string) (*Server, func(...store.Op)) {
	t.Helper()
	s := &Server{store: store.New()}
	write := func(ops ...store.Op) {
		t.Helper()
		if err := guardWrite(s.store, ops...); err != nil {
			t.Fatal(err)
		}
	}
	n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "edge"}, Status: spec.NodeStatus{Ready: true, IP: "10.0.0.1"}}
	write(store.Put(n.Object()))
	for _, name := range []string{"s", "preview"} {
		svc := &spec.Service{Meta: spec.Meta{Kind: spec.KindService, Name: name}}
		svc.Spec.Ports = []spec.Port{{Name: "http"}}
		svc.Spec.Ready = &spec.Probe{TCP: true}
		in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: name + "-1", Owner: svc.Ref()}, Spec: spec.InstanceSpec{Generation: 1, Desired: spec.DesiredRun, Node: "edge", Ports: map[string]int{"http": 20000}}, Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, ReadySince: time.Unix(1, 0)}}
		write(store.Put(svc.Object()), store.Put(in.Object()))
	}
	objs, err := spec.ParseYAML([]byte(route + `  limits: {backendTimeout: 1s}
  canaryMetrics: {ingress: [edge], minRequests: 1, maxP99: 1s` + limits + `}
`))
	if err != nil {
		t.Fatal(err)
	}
	ops := []store.Op{store.Put(objs[0])}
	if err := s.armCanaries(ops); err != nil {
		t.Fatal(err)
	}
	write(ops...)
	return s, write
}

func testMetricsBeforeAppend(t *testing.T, route string, weight int) {
	s, write := measuredServer(t, route, "")
	now := time.Now().UTC().Add(-5 * time.Second)
	plan := func() *store.Batch {
		v, errs := ctrl.Load(s.store)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		v.Now, v.TTL, v.LeaderTerm, v.Seen = now, time.Minute, 1, map[string]time.Time{"edge": now}
		return s.canaryBatch(v, v.Routes["split"], 0)
	}
	commit := func() {
		t.Helper()
		b := plan()
		if b == nil {
			t.Fatal("missing change")
		}
		if err := b.BeforeAppend(); err != nil {
			t.Fatal(err)
		}
		write(b.Ops...)
	}
	read := func() *spec.Route { v, _ := ctrl.Load(s.store); return v.Routes["split"] }
	report := func(count, fail uint64) {
		p := spec.CanaryReport{Window: spec.CanaryWindow(read()), Stream: "1234567890abcdef", Elapsed: time.Duration(count+1) * time.Second, Requests: count, Errors: fail}
		s.traffic.record("edge", s.store.Get(spec.KindNode, "edge").Version, now, time.Minute, []spec.CanaryReport{p})
	}
	commit() // zero-weight preflight
	if plan() != nil || read().Status.Weight != 0 {
		t.Fatal("advanced without ingress")
	}
	report(0, 0)
	commit() // first step
	if st := read().Status; st.Weight != weight || st.Phase == "promoted" || st.MetricTerm != 0 || !st.Since.IsZero() {
		t.Fatalf("step skipped observation or reused preflight: %+v", st)
	}
	commit() // start observation
	report(0, 0)
	commit() // baseline
	now = now.Add(time.Second)
	report(1, 0)
	b := plan()
	if b == nil || b.BeforeAppend() != nil {
		t.Fatal("no automatic advance")
	}
	now = now.Add(time.Second)
	report(2, 1)
	if err := b.BeforeAppend(); !errors.Is(err, errTrafficChanged) {
		t.Fatalf("late error ignored: %v", err)
	}
	commit()
	if st := read().Status; st.Phase != "rolledBack" || st.Weight != 0 {
		t.Fatal(st)
	}
}
