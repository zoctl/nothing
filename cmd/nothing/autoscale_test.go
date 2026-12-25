package main

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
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

func TestAutoscaleFlags(t *testing.T) {
	for _, args := range []string{
		"web", "--max 0 web", "--max 3 --min 0 web", "--max 3 --min 4 web",
		"--max 3 --target 101 web", "--max 3 --target 0 web", "--max 3 --sample 0s web",
		"--max 3 --stabilize -1s web", "--max 3 ../web", "--max 3 web api",
	} {
		if err := autoscale(t.Context(), io.Discard, nil, strings.Fields(args)); err == nil {
			t.Errorf("accepted %q", args)
		}
	}
}

type autoscaleCase struct {
	name, flags string
	load        float64 // total cores across two 500m replicas
	write       int     // expected new count, 0 for no POST
	want        string  // output substring, empty for an error
}

func TestAutoscale(t *testing.T) {
	for _, tc := range []autoscaleCase{
		{"preview", "", 2, 0, "CPU 200.0% (target 70%) replicas 2 -> 3 (dry run)"},
		{"up", "--apply", 2, 3, "2 -> 3"},
		{"target", "--apply --target 40 --sample 3s", 0.5, 3, "CPU 50.0% (target 40%)"},
		{"down", "--apply", 0, 1, "2 -> 1"},
		{"small skew", "--apply", 0, 1, "2 -> 1"},
		{"too busy for one", "--apply", 0.5, 0, "unchanged"},
		{"near target", "--apply", 0.75, 0, "unchanged"},
		{"upper bound", "--apply --max 2", 2, 0, "unchanged"},
		{"lower bound", "--apply --min 2", 0, 0, "unchanged"},
		{"minAvailable", "--apply", 0, 0, "unchanged"},
		{"recent update", "--apply --stabilize 20m", 2, 0, "stabilizing"},
		{"rollout", "--apply", 2, 0, "rollout not ready"},
		{"guard", "--apply", 2, 0, "rollout not ready"},
		{"every", "--apply", 2, 0, ""},
		{"no reservation", "--apply", 2, 0, ""},
		{"recently ready", "--apply", 2, 0, ""},
		{"missing instance", "--apply", 2, 0, ""},
		{"old template", "--apply", 2, 0, ""},
		{"restarted", "--apply", 2, 0, ""},
		{"missing sample", "--apply", 0, 0, ""},
		{"missing CPU", "--apply", 0, 0, ""},
		{"process only", "--apply", 0, 0, ""},
		{"missing usage", "--apply", 0, 0, ""},
		{"zero usage", "--apply", 0, 0, ""},
		{"missing identity", "--apply", 0, 0, ""},
		{"shared cgroup", "--apply", 0, 0, ""},
		{"replaced cgroup", "--apply", 0, 0, ""},
		{"stale counter", "--apply", 0, 0, ""},
		{"future counter", "--apply", 0, 0, ""},
		{"node error", "--apply", 0, 0, ""},
		{"duplicate", "--apply", 2, 0, ""},
		{"no processes", "--apply", 0, 0, ""},
		{"wrong UID", "--apply", 2, 0, ""},
		{"wrong node", "--apply", 2, 0, ""},
		{"stale", "--apply", 2, 0, ""},
		{"slow recheck", "--apply", 2, 0, ""},
		{"future", "--apply", 2, 0, ""},
		{"reset", "--apply", 0, 0, ""},
		{"recreated", "--apply", 2, 0, ""},
		{"relabeled", "--apply", 2, 0, ""},
		{"changed generation", "--apply", 2, 0, ""},
		{"conflict", "--apply", 2, 3, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, tc.run)
		})
	}
}

func (tc autoscaleCase) run(t *testing.T) {
	start := time.Now()
	s := spec.Service{}
	s.Kind, s.Name, s.UID, s.Generation = spec.KindService, "web", 7, 4
	s.Version = 11
	s.Labels = map[string]string{"team": "apps"}
	s.Updated = start.Add(-10 * time.Minute)
	s.Spec.Replicas, s.Spec.Run.Exec = new(2), "serve"
	s.Spec.Resources = &spec.Resources{CPU: 500, Memory: 128}
	s.Status = spec.ServiceStatus{Generation: 4, Replicas: 2, Updated: 2, Ready: 2}
	switch tc.name {
	case "every":
		s.Spec.Every = true
	case "minAvailable":
		s.Spec.MinAvailable = 2
	case "rollout":
		s.Status.Updated--
	case "guard":
		s.Status.Guard = spec.GuardStatus{UID: s.UID, Generation: 4}
	case "no reservation":
		s.Spec.Resources = nil
	}
	var ins []spec.Instance
	for _, name := range []string{"web-a", "web-b"} {
		// Two instances made in one batch can have the same UID.
		in := spec.Instance{}
		in.Kind, in.Name, in.Owner, in.UID = spec.KindInstance, name, s.Ref(), 9
		in.Version = 10
		in.Spec = spec.InstanceSpec{Node: "n1", Generation: 3, Desired: spec.DesiredRun, Template: s.Spec.Template}
		in.Status = spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, ReadySince: s.Updated}
		ins = append(ins, in)
	}
	reads, lists, samples, posts := 0, 0, 0, 0
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.Method + " " + r.URL.RequestURI() {
		case "GET /v1/objects/Service/web":
			reads++
			if reads == 2 {
				switch tc.name {
				case "slow recheck":
					<-time.After(scaleFresh + time.Second)
				case "recreated":
					s.UID++
				case "relabeled":
					s.Labels["team"] = "ops"
				case "changed generation":
					s.Generation++
				}
			}
			enc.Encode(s)
		case "GET /v1/objects/Instance":
			lists++
			switch tc.name {
			case "recently ready":
				ins[0].Status.ReadySince = start
			case "missing instance":
				ins = ins[:1]
			case "old template":
				ins[0].Spec.Template.Run.Exec = "old"
			case "restarted":
				ins[0].Status.Restarts = lists
			}
			enc.Encode(ins)
		case "GET /v1/top":
			samples++
			// Workers can exit between samples, leaving a flat process sum
			// even when the cumulative counter calls for another replica.
			usec := uint64((10 + tc.load*time.Since(start).Seconds()/2) * 1e6)
			u := &node.Usage{Time: time.Now(), Instances: []node.InstanceUsage{
				{Name: "web-a", UID: 9, CPU: 1, Procs: 1, CgroupCPU: &node.CgroupCPU{ID: "a", Time: time.Now(), UsageUsec: &usec}},
				{Name: "web-b", UID: 9, CPU: 1, Procs: 1, CgroupCPU: &node.CgroupCPU{ID: "b", Time: time.Now(), UsageUsec: &usec}},
			}}
			top := server.TopNode{Node: "n1", Usage: u}
			if samples == 1 && tc.name == "missing CPU" {
				// An absent field mustn't look like zero usage.
				fmt.Fprintf(w, `[{"node":"n1","usage":{"time":%q,"instances":[{"name":"web-a","uid":9,"procs":1},{"name":"web-b","uid":9,"procs":1,"cpu":10}]}}]`, start.Format(time.RFC3339Nano))
				return
			}
			cpu := u.Instances[0].CgroupCPU
			// Keep both samples invalid: a reset or a change of identity
			// must not mask accepting a missing or zero counter as idle.
			switch tc.name {
			case "small skew":
				cpu.Time = cpu.Time.Add(50 * time.Millisecond)
			case "process only":
				u.Instances[0].CgroupCPU = nil
			case "missing usage":
				cpu.UsageUsec = nil
			case "zero usage":
				cpu.UsageUsec = new(uint64)
			case "missing identity":
				cpu.ID = ""
			case "shared cgroup":
				cpu.ID = "b"
			}
			if samples == 2 {
				switch tc.name {
				case "replaced cgroup":
					cpu.ID = "new"
				case "stale counter":
					cpu.Time = start
				case "future counter":
					cpu.Time = time.Now().Add(time.Minute)
				case "node error":
					top.Error = "not ready"
				case "future":
					u.Time = time.Now().Add(time.Minute)
				case "missing sample":
					u.Instances = u.Instances[:1]
				case "duplicate":
					u.Instances = append(u.Instances, u.Instances[0])
				case "no processes":
					u.Instances[1].Procs = 0
				case "wrong UID":
					u.Instances[0].UID++
				case "wrong node":
					top.Node = "n2"
				case "stale":
					u.Time = start.Add(-time.Minute)
				case "reset":
					cpu.UsageUsec = new(uint64(1))
				}
			}
			enc.Encode([]server.TopNode{top, {Node: "n3", Error: "offline"}})
		case "POST /v1/apply-checked":
			posts++
			if tc.write == 0 || posts != 1 || reads != 2 || lists != 2 || samples != 2 {
				t.Fatalf("unexpected apply: reads=%d lists=%d samples=%d posts=%d", reads, lists, samples, posts)
			}
			tc.checkApply(t, r.Body, s)
			if tc.name == "conflict" {
				http.Error(w, "generation changed", http.StatusConflict)
				return
			}
			fmt.Fprint(w, `[{"ref":"Service/web","action":"changed"}]`)
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL)
		}
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out strings.Builder
	err := autoscale(t.Context(), &out, c, strings.Fields("--max 8 "+tc.flags+" web"))
	if (err != nil) != (tc.want == "") || !strings.Contains(out.String(), tc.want) || (posts == 1) != (tc.write != 0) {
		t.Fatalf("posts=%d out=%q err=%v", posts, out.String(), err)
	}
}

func (tc autoscaleCase) checkApply(t *testing.T, body io.Reader, s spec.Service) {
	t.Helper()
	var req struct {
		Objects []json.RawMessage
		Members map[string]server.Match
		Expect  map[string]server.Match
	}
	if err := json.NewDecoder(body).Decode(&req); err != nil || len(req.Objects) != 1 || req.Expect[s.Ref()] != (server.Match{UID: 7, Version: 11}) {
		t.Fatalf("apply: %+v, %v", req, err)
	}
	if len(req.Members) != 2 || req.Members["web-a"] != (server.Match{UID: 9, Version: 10}) {
		t.Fatal("missing replica conditions")
	}
	batch := req.Objects
	got, err := spec.ParseJSON(batch[0])
	s.Spec.Replicas = &tc.write
	if err != nil || got.Ref() != s.Ref() || !maps.Equal(got.Labels, s.Labels) || string(got.Spec) != string(s.SpecJSON()) {
		t.Fatalf("apply: %s, %v", batch[0], err)
	}
}
