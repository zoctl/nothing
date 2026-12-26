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
	for _, args := range []string{"", "../web", "a b", "-o yaml web", "-count 19 web", "-count 1441 web", "-interval 4s web", "-interval 301s web", "--apply web"} {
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
