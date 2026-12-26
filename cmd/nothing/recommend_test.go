package main

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func TestRecommendFlags(t *testing.T) {
	for _, args := range []string{
		"", "../web", "a b", "-o yaml web", "-count 19 web", "-count 1441 web", "-interval 4s web", "-interval 301s web",
		"--apply web", "-history= web", "-count 20 -history x web", "-history x -interval 30s web",
	} {
		if err := recommend(t.Context(), io.Discard, nil, strings.Fields(args)); err == nil {
			t.Fatalf("accepted %q", args)
		}
	}
}

func TestRecommend(t *testing.T) {
	for _, tc := range []string{"text", "json", "cancel", "service changed", "restarted", "rollout", "recent", "stale", "missing", "zero", "reset", "cgroup", "wrong UID", "slow recheck"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testRecommendation(t, tc) })
		})
	}
}

func testRecommendation(t *testing.T, tc string) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	start := time.Now()
	var s spec.Service
	s.Kind, s.Name, s.UID, s.Version, s.Generation = spec.KindService, "web", 4, 6, 2
	s.Created = start.Add(-24 * time.Hour)
	s.Updated = start.Add(-time.Hour)
	s.Spec.Replicas, s.Spec.Run.Exec = new(2), "private-command"
	s.Spec.Resources = &spec.Resources{CPU: 500, Memory: 128, Limit: &spec.Limit{Memory: 256}}
	s.Status = spec.ServiceStatus{Generation: 2, Replicas: 2, Ready: 2, Updated: 2}
	if tc == "rollout" {
		s.Status.Ready--
	}
	if tc == "recent" {
		s.Updated = start
	}
	var ins []spec.Instance
	for _, name := range []string{"web-a", "web-b"} {
		var in spec.Instance
		in.Kind, in.Name, in.UID, in.Version, in.Owner = spec.KindInstance, name, 5, 6, s.Ref()
		in.Spec = spec.InstanceSpec{Node: "n1", Generation: 2, Desired: spec.DesiredRun, Template: s.Spec.Template}
		in.Status = spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, ReadySince: s.Updated}
		ins = append(ins, in)
	}
	reads, lists, samples := 0, 0, 0
	h := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		enc := json.NewEncoder(w)
		switch req.Method + " " + req.URL.RequestURI() {
		case "GET /v1/objects/Service/web":
			reads++
			if reads == 2 {
				if tc == "service changed" {
					s.Version++
				}
				if tc == "slow recheck" {
					<-time.After(11 * time.Second)
				}
			}
			enc.Encode(s)
		case "GET /v1/objects/Instance":
			lists++
			if lists == 2 && tc == "restarted" {
				ins[0].Status.Restarts++
			}
			enc.Encode(ins)
		case "GET /v1/top":
			// One CPU spike, then 200m on the busiest replica. Memory
			// peaks on the other replica at the baseline only.
			elapsed := uint64(time.Since(start).Microseconds())
			a, b := uint64(100)+elapsed/5, uint64(100)+elapsed/10
			if samples > 0 {
				a += 4000000
			}
			mem := uint64(64 << 20)
			if samples == 0 {
				mem = 100 << 20
			}
			u := &node.Usage{Time: time.Now(), Instances: []node.InstanceUsage{
				{Name: "web-a", UID: 5, Procs: 1, CgroupCPU: &node.CgroupCPU{ID: "a", Time: time.Now(), UsageUsec: &a}, CgroupMemory: new(uint64(32 << 20))},
				{Name: "web-b", UID: 5, Procs: 1, CgroupCPU: &node.CgroupCPU{ID: "b", Time: time.Now(), UsageUsec: &b}, CgroupMemory: &mem, Memory: 1 << 30},
			}}
			samples++
			if samples == 10 {
				in := &u.Instances[1]
				switch tc {
				case "cancel":
					cancel()
				case "missing":
					in.CgroupMemory = nil
				case "zero":
					mem = 0
				case "stale":
					u.Time = start
				case "cgroup":
					in.CgroupCPU.ID = "new"
				case "reset":
					b = 1
				case "wrong UID":
					in.UID++
				}
			}
			enc.Encode([]server.TopNode{{Node: "n1", Usage: u}})
		default:
			t.Fatalf("unexpected %s %s", req.Method, req.URL)
		}
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out strings.Builder
	args := []string{"web"}
	if tc != "text" {
		args = []string{"-o", "json", "-interval", "5s", "-count", "20", "web"}
	}
	err := recommend(ctx, &out, c, args)
	if tc != "json" && tc != "text" {
		if err == nil || out.Len() != 0 {
			t.Fatalf("expected failure without report, got %v %q", err, out.String())
		}
		return
	}
	if err != nil || reads != 2 || lists != 2 || samples != 21 || strings.Contains(out.String(), "private-command") {
		t.Fatalf("reads=%d lists=%d samples=%d err=%v", reads, lists, samples, err)
	}
	if tc == "text" {
		for _, want := range []string{"20 intervals over 10m0s (read only)", "reserved 500m CPU, 128 MiB", "Suggested CPU reservation: 250m", "Suggested memory reservation: 125 MiB"} {
			if !strings.Contains(out.String(), want) {
				t.Error(out.String())
			}
		}
		return
	}
	var r sizingReport
	if err := json.Unmarshal([]byte(out.String()), &r); err != nil {
		t.Fatal(err)
	}
	if r.UID != 4 || r.Replicas != 2 || r.Generation != 2 || r.P95 != 200 || r.Peak != 100<<20 || r.CPU != 250 || r.Memory != 125 ||
		len(r.History) != 21 || r.History[0].CPU != nil || r.History[1].CPU == nil || *r.History[1].CPU != 1000 ||
		r.History[20].CPU == nil || *r.History[20].CPU != 200 || !r.History[20].At.Equal(start.Add(100*time.Second)) {
		t.Fatal(out.String())
	}
	if r.Interval != "5s" || r.Windows != 1 || !r.Created.Equal(s.Created) {
		t.Fatal("missing window metadata")
	}
	// Replay an earlier busy window and the just-collected window. Ignore
	// saved suggestions and free text, and don't query the agents again.
	first := r
	for i := range first.History {
		p := &first.History[i]
		p.At = p.At.Add(-time.Hour)
		if i > 0 {
			p.CPU = new(400.0)
		}
	}
	first.History[0].Memory = 128 << 20
	first.Notes = []string{"private-command"}
	line, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	path := write(t, "windows", string(line)+"\n"+out.String())
	for _, format := range []string{"", "json"} {
		out.Reset()
		if err := recommend(ctx, &out, c, []string{"-history", path, "-o", format, "web"}); err != nil {
			t.Fatal(err)
		}
		if samples != 21 || lists != 2 || strings.Contains(out.String(), "private-command") {
			t.Fatal("re-sampled or echoed saved text")
		}
		if format == "" {
			for _, want := range []string{"40 intervals over 3m20s", "2 windows", "500m", "160 MiB"} {
				if !strings.Contains(out.String(), want) {
					t.Error(out.String())
				}
			}
		} else {
			var agg sizingReport
			if err := json.Unmarshal([]byte(out.String()), &agg); err != nil || agg.Windows != 2 || agg.CPU != 500 || agg.Memory != 160 ||
				agg.P95 != 400 || len(agg.History) != 42 || agg.History[21].CPU != nil {
				t.Fatal("wrong aggregate", err)
			}
		}
	}
}

func TestSizingHistoryRefusals(t *testing.T) {
	now := time.Now().UTC()
	live := sizingReport{Service: "web", UID: 3, Generation: 2, Created: now.Add(-40 * 24 * time.Hour), Replicas: 2}
	window := func(at time.Time, interval time.Duration) sizingReport {
		w := live
		w.Windows, w.Interval = 1, interval.String()
		w.History = []sizingPoint{{At: at, Memory: 50}}
		for range 20 {
			at = at.Add(interval)
			w.History = append(w.History, sizingPoint{At: at, CPU: new(180.0), Memory: 60})
		}
		return w
	}
	encode := func(w sizingReport) string {
		b, err := json.Marshal(w)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	first := encode(window(now.Add(-time.Hour), time.Minute))
	second := window(now.Add(-30*time.Minute), time.Minute)
	for name, change := range map[string]func(*sizingReport){
		"service":        func(w *sizingReport) { w.Service = "other" },
		"recreated":      func(w *sizingReport) { w.UID++ },
		"creation time":  func(w *sizingReport) { w.Created = now },
		"generation":     func(w *sizingReport) { w.Generation++ },
		"replicas":       func(w *sizingReport) { w.Replicas++ },
		"already merged": func(w *sizingReport) { w.Windows = 2 },
		"short":          func(w *sizingReport) { w.History = w.History[:20] },
		"baseline":       func(w *sizingReport) { w.History[0].CPU = new(0.0) },
		"missing":        func(w *sizingReport) { w.History[2].CPU = nil },
		"negative":       func(w *sizingReport) { w.History[2].CPU = new(-1.0) },
		"zero memory":    func(w *sizingReport) { w.History[2].Memory = 0 },
		"gap":            func(w *sizingReport) { w.History[20].At = w.History[20].At.Add(time.Minute) },
		"duplicate time": func(w *sizingReport) { w.History[1].At = w.History[0].At },
		"future":         func(w *sizingReport) { *w = window(now, time.Minute) },
		"old":            func(w *sizingReport) { *w = window(now.Add(-31*24*time.Hour), time.Minute) },
	} {
		w := window(second.History[0].At, time.Minute)
		change(&w)
		r := live
		if err := r.addWindow([]byte(encode(w)), now); err == nil || len(r.History) != 0 {
			t.Error("accepted", name)
		}
	}
	for _, bad := range []string{first, encode(window(now.Add(-45*time.Minute), time.Minute)), encode(window(now.Add(-30*time.Minute), 30*time.Second)), `{"private-data":1}`, `{"uid":3,` + first[1:], ""} {
		path := write(t, "history", first+"\n"+bad+"\n")
		r := live
		if err := r.replay(t.Context(), path, nil); err == nil || !strings.Contains(err.Error(), "line 2:") || strings.Contains(err.Error(), "private-data") {
			t.Error(err)
		}
	}
}

func TestSizingLimits(t *testing.T) {
	for _, tc := range []struct {
		res              *spec.Resources
		cpu              float64
		wantCPU, wantMem int
		why              string
	}{
		{nil, 0, 0, 0, "idle"},
		{nil, 5, 10, 0, "default CPU share"},
		{&spec.Resources{Memory: 200}, 101, 127, 0, "hard cap"},
		{&spec.Resources{Memory: 100}, 101, 127, 125, "headroom"},
		{&spec.Resources{Limit: &spec.Limit{CPU: 125, Memory: 120}}, 100, 125, 0, "limit.memory"},
		{&spec.Resources{Limit: &spec.Limit{CPU: 125, Memory: 125}}, 101, 0, 125, "limit.cpu"},
	} {
		var r sizingReport
		for range 20 {
			r.History = append(r.History, sizingPoint{CPU: &tc.cpu, Memory: 100 << 20})
		}
		if err := r.summarize(tc.res); err != nil || r.CPU != tc.wantCPU || r.Memory != tc.wantMem || !strings.Contains(strings.Join(r.Notes, " "), tc.why) {
			t.Fatal(tc, r, err)
		}
	}
	var r sizingReport
	for range 20 {
		r.History = append(r.History, sizingPoint{CPU: new(100.0), Memory: math.MaxUint64})
	}
	if r.summarize(nil) == nil {
		t.Fatal("accepted overflow")
	}
}
