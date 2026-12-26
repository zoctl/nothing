package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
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
		"--max 3 --pool-cost --apply web",
		"--max 3 --target 101 web", "--max 3 --target 0 web", "--max 3 --sample 0s web",
		"--max 3 --stabilize -1s web", "--max 3 ../web", "--max 3 web api",
		"--max 3 --max-growth 0 web", "--max 3 --scale-down-delay -1s web",
		"--max 3 --scheduled-min 4=@hourly web", "--max 3 --min 2 --scheduled-min 1=@daily web",
		"--max 3 --scheduled-min 3=invalid web", "--max 3 --scheduled-min bad web",
		"--max 3 --metrics f web", "--max 3 --threshold latency=1 web",
		"--max 3 --metrics f --per-replica queue=0 web", "--max 3 --metrics f --threshold p95=NaN web",
		"--max 3 --metrics f --per-replica q=1 --threshold q=2 web",
		"--max 3 --interval 9s web", "--max 3 --interval 0s web", "--max 3 --interval 25h web",
		"--max 3 --scale-down-window 1m web", "--max 3 --interval 1m --scale-down-window 0s web",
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
		{"pool cost", "--pool-cost --max-growth 4", 2, 0, `Additional replicas: 1 fit now, 2 covered by Pools, 1 still waiting
Pool/cloud desired now 0, next pass without/with growth 0/1, estimate 0/30 milliUSD/h (budget 50)
Pool/spare desired now 0, next pass without/with growth 0/0, cost unknown`},
		{"pool stale", "--pool-cost", 2, 0, ""},
		{"pool replaced", "--pool-cost", 2, 0, ""},
		{"pool unavailable", "--pool-cost", 2, 0, ""},
		{"pool lagging", "--pool-cost", 2, 0, ""},
		{"pool shrink", "--pool-cost", 0, 0, "2 -> 1 (dry run)"},
		{"up", "--apply", 2, 3, "2 -> 3"},
		{"growth cap", "--apply --max-growth 2", 2, 4, "2 -> 4"},
		{"CPU demand", "--apply --max-growth 6", 2, 6, "2 -> 6"},
		{"growth ceiling", "--apply --max-growth 6 --max 3", 2, 3, "2 -> 3"},
		{"down delay", "--apply --scale-down-delay 11m", 0, 0, "waiting for scale-down delay"},
		{"newest ready", "--apply --scale-down-delay 5m", 0, 0, "waiting for scale-down delay"},
		{"delay expired", "--apply --scale-down-delay 10m", 0, 1, "2 -> 1"},
		{"delay permits growth", "--apply --scale-down-delay 20m", 2, 3, "2 -> 3"},
		{"scheduled", "--apply --scheduled-min 5=@hourly --max-growth 2", 0, 4, "minimum 5"},
		{"scheduled preview", "--scheduled-min 3=@hourly", 0, 0, "2 -> 3 (dry run)"},
		{"schedule expired", "--scheduled-min 5=@hourly --sample 60s --apply", 0, 1, "minimum 1"},
		{"queue", "--per-replica queue=20 --max-growth 4 --apply", 0, 5, "queue 81 (target 20 per replica)"},
		{"latency", "--threshold p95=100 --max-growth 4 --apply", 0, 3, "p95 255.5 (threshold 100)"},
		{"latency holds", "--threshold p95=250 --apply", 0, 0, "unchanged"},
		{"queue holds", "--per-replica queue=80 --apply", 0, 0, "unchanged"},
		{"all idle", "--per-replica queue=100 --threshold p95=500 --apply", 0, 1, "2 -> 1"},
		{"CPU wins", "--per-replica queue=20 --threshold p95=100 --max-growth 4 --apply", 2, 6, "2 -> 6"},
		{"metric preview", "--threshold p95=100", 0, 0, "2 -> 3 (dry run)"},
		{"metric missing", "--threshold other=1 --apply", 2, 0, ""},
		{"metric stale", "--per-replica queue=100 --sample 11s --apply", 0, 0, ""},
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
	s, ins := scaleFixtures()
	start := time.Now()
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
	tc.sample(t, start, s, ins)
}

func scaleFixtures() (spec.Service, []spec.Instance) {
	start := time.Now()
	s := spec.Service{}
	s.Kind, s.Name, s.UID, s.Generation = spec.KindService, "web", 7, 4
	s.Version = 11
	s.Labels = map[string]string{"team": "apps"}
	s.Updated = start.Add(-10 * time.Minute)
	s.Spec.Replicas, s.Spec.Run.Exec = new(2), "serve"
	s.Spec.Resources = &spec.Resources{CPU: 500, Memory: 128}
	s.Status = spec.ServiceStatus{Generation: 4, Replicas: 2, Updated: 2, Ready: 2}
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
	return s, ins
}

func (tc autoscaleCase) sample(t *testing.T, start time.Time, s spec.Service, ins []spec.Instance) {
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
		case "GET /v1/status":
			if !strings.Contains(tc.flags, "--pool-cost") || tc.load == 0 {
				t.Fatalf("unexpected preview: %s", r.URL)
			}
			fmt.Fprintf(w, `{"caught_up":%t}`, tc.name != "pool lagging")
		case "GET /v1/objects/Node":
			fmt.Fprint(w, `[{"kind":"Node","name":"n1","status":{"ready":true,"cpu":1500,"memory":1024,"runtimes":["exec"]}}]`)
		case "GET /v1/objects/Pool":
			if tc.name == "pool unavailable" {
				http.Error(w, "unavailable", 503)
				return
			}
			fmt.Fprint(w, `[
				{"kind":"Pool","name":"cloud","spec":{"labels":{"pool":"cloud"},"max":9,
				 "node":{"cpu":1000,"memory":1024,"runtimes":["exec"]},
				 "hourlyBudget":{"machineMilliUSD":30,"limitMilliUSD":50}}},
				{"kind":"Pool","name":"spare","spec":{"max":0,"labels":{"pool":"spare"}}}]`)
		case "GET /v1/objects/Job":
			fmt.Fprint(w, `[]`)
		case "GET /v1/objects/Service":
			if tc.name == "pool stale" {
				s.Version++
			}
			enc.Encode([]spec.Service{s})
		case "GET /v1/objects/Instance":
			lists++
			if lists == 3 && tc.name == "pool replaced" {
				ins[0].UID++
			}
			switch tc.name {
			case "newest ready":
				ins[1].Status.ReadySince = start.Add(-3 * time.Minute)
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
	args := strings.Fields("--max 8 " + tc.flags)
	if strings.Contains(tc.flags, "--per-replica") || strings.Contains(tc.flags, "--threshold") {
		path := filepath.Join(t.TempDir(), "metrics")
		data := "Service/web 7 11 " + start.UTC().Format(time.RFC3339) + "\nqueue 81\np95 255.5\n"
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		args = append(args, "--metrics", path)
	}
	err := autoscale(t.Context(), &out, c, append(args, "web"))
	if err != nil && strings.Contains(out.String(), "Additional replicas:") {
		t.Fatalf("partial Pool preview: %s", &out)
	}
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

func TestAutoscaleInterval(t *testing.T) {
	for _, tc := range []struct {
		name          string
		rounds, write int
	}{
		{"idle", 3, 1}, {"preview", 3, 0}, {"busy", 2, 3},
		{"member changed", 4, 1}, {"service changed", 4, 1}, {"recreated", 2, 0},
		{"conflict", 3, 1}, {"late", 4, 1}, {"hold", 5, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, ins := scaleFixtures()
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
				defer cancel()
				var reads, samples, posts int
				start := time.Now()
				h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					enc := json.NewEncoder(w)
					switch r.URL.Path {
					case "/v1/objects/Service/web":
						reads++
						if reads == 3 {
							switch tc.name {
							case "member changed":
								ins[1].Version++
							case "service changed":
								s.Version++
							case "recreated":
								s.UID++
							case "late":
								<-time.After(scaleFresh + time.Second)
							}
						}
						enc.Encode(s)
					case "/v1/objects/Instance":
						enc.Encode(ins)
					case "/v1/top":
						samples++
						usec := uint64(1)
						if samples >= 4 {
							switch tc.name {
							case "busy":
								usec += 5000000
							case "hold":
								usec += 1500000 // 60% across both replicas: hold the current count
							}
						}
						usage := &node.Usage{Time: time.Now()}
						for _, in := range ins {
							usage.Instances = append(usage.Instances, node.InstanceUsage{Name: in.Name, UID: in.UID, Procs: 1, CgroupCPU: &node.CgroupCPU{ID: in.Name, Time: time.Now(), UsageUsec: &usec}})
						}
						enc.Encode([]server.TopNode{{Node: "n1", Usage: usage}})
					case "/v1/apply-checked":
						posts++
						if tc.write == 0 || posts != 1 || reads != 2*tc.rounds || samples != reads {
							t.Fatalf("unexpected apply: %d reads, %d samples, %d posts", reads, samples, posts)
						}
						var req checkedApply
						if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Objects) != 1 || req.Expect[s.Ref()].Version != s.Version || req.Members["web-b"].Version != ins[1].Version {
							t.Fatalf("bad checks: %v %+v", err, req)
						}
						var change spec.ServiceSpec
						if json.Unmarshal(req.Objects[0].Spec, &change) != nil || change.Replicas == nil || *change.Replicas != tc.write {
							t.Fatalf("change: %+v", change)
						}
						if tc.name == "conflict" {
							http.Error(w, "changed", 409)
							return
						}
						fmt.Fprint(w, `[{"ref":"Service/web","action":"changed"}]`)
					default:
						t.Fatal(r.URL)
					}
				})
				c := &api.Client{Addrs: []string{"https://example.com"}, Token: "test", HTTP: &http.Client{Transport: handlerTransport{h}}}
				args := strings.Fields("--max 8 --interval 10s --scale-down-window 30s")
				if tc.name != "preview" {
					args = append(args, "--apply")
				}
				// Stop halfway through the wait, not when the next pass starts.
				duration := time.Duration(tc.rounds)*15*time.Second - 5*time.Second
				if tc.name == "late" {
					duration += scaleFresh + time.Second
				}
				time.AfterFunc(duration, cancel)
				var out strings.Builder
				err := autoscale(ctx, &out, c, append(args, "web"))
				switch tc.name {
				case "conflict":
					if err == nil || !strings.Contains(err.Error(), "409") {
						t.Fatal(err)
					}
				case "recreated":
					if err == nil || !strings.Contains(err.Error(), "replaced") || reads != 3 || samples != 2 {
						t.Fatal(err, reads, samples)
					}
				default:
					if err != nil || time.Since(start) != duration || reads != 2*tc.rounds || samples != reads || ctx.Err() == nil {
						t.Fatal(err, time.Since(start), reads, samples, out.String())
					}
				}
				if (tc.write > 0) != (posts == 1) || !strings.Contains(out.String(), "waiting for low demand") || (tc.name == "preview" && !strings.Contains(out.String(), "2 -> 1 (dry run)")) {
					t.Fatal(posts, out.String())
				}
			})
		})
	}
}

func TestAutoscaleIntervalCredentials(t *testing.T) {
	for _, c := range []*api.Client{{Addrs: []string{"https://example.com"}}, {Token: "test", Addrs: []string{"https://example.com", "http://example.com"}}} {
		c.HTTP = &http.Client{Transport: handlerTransport{http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("unexpected request") })}}
		if err := autoscale(t.Context(), io.Discard, c, strings.Fields("--max 8 --interval 1m web")); err == nil {
			t.Fatal("accepted unsafe client")
		}
	}
}
func TestAutoscaleSchedules(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	var p scalePolicy
	p.flags(fs)
	if err := fs.Parse([]string{"--max", "8", "--max-growth", "5", "--scheduled-min", "6=* 12 * * 1-5", "--scheduled-min", "4=* 8-17 * * 1-5"}); err != nil {
		t.Fatal(err)
	}
	if err := p.validate(); err != nil {
		t.Fatal(err)
	}
	for stamp, want := range map[string]int{
		"2026-03-02T07:59:59Z":      1,
		"2026-03-02T08:00:00Z":      4,
		"2026-03-02T05:15:00-07:00": 6,
		"2026-03-02T18:00:00Z":      1,
		"2026-03-07T12:00:00Z":      1,
	} {
		at, err := time.Parse(time.RFC3339, stamp)
		if err != nil {
			t.Fatal(err)
		}
		got, _, err := p.decide(2, 0, scaleObservation{}, at)
		if got != want || err != nil {
			t.Errorf("%s: got %d (%v), want %d", stamp, got, err, want)
		}
	}
}

func TestAutoscaleMetricFile(t *testing.T) {
	var s spec.Service
	s.Kind, s.Name, s.UID, s.Version = spec.KindService, "web", 7, 11
	path := filepath.Join(t.TempDir(), "metrics")
	const header = "Service/web 7 11 2026-01-02T15:04:05Z\n"
	const good = header + "queue 0\n"
	for _, data := range []string{
		"", strings.Repeat("x", 65537), strings.TrimSuffix(good, "\n"),
		strings.Replace(good, "web", "other", 1), strings.Replace(good, "7 11", "6 11", 1), strings.Replace(good, "7 11", "7 10", 1),
		strings.Replace(good, "2026", "9999", 1), strings.Replace(good, "2026", "bad", 1),
		good + "queue 2\n", good + "broken\n", header + "queue -1\n", header + "queue Inf\n", header + "queue NaN\n",
		header + "queue 0." + strings.Repeat("0", 400) + "1\n", header + "queue " + strings.Repeat("9", 400) + "\n",
	} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		var obs scaleObservation
		if err := obs.readMetrics(path, &s); err == nil {
			t.Errorf("accepted %.80q", data)
		}
	}
}

func TestAutoscaleMetricBounds(t *testing.T) {
	p := scalePolicy{floor: 1, ceiling: 10, target: 70, growth: math.MaxInt, metrics: []scaleMetric{{name: "q", target: 0.1, perReplica: true}}}
	now := time.Now()
	obs := scaleObservation{stableSince: now, measured: now, metrics: map[string]float64{"q": math.MaxFloat64}}
	if got, _, err := p.decide(2, 0, obs, now); err != nil || got != 10 {
		t.Fatalf("large input: %d %v", got, err)
	}
	obs.measured = now.Add(-time.Second)
	if _, _, err := p.decide(2, 0, obs, now); err == nil {
		t.Error("accepted pre-rollout sample")
	}
}
