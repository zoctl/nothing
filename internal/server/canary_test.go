package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const stagedRoute = `kind: Route
name: split
spec:
  host: web.example.com
  service: s
  canaryService: preview
  port: http
  canarySteps: [{weight: 5, observe: 1s}, {weight: 25, observe: 1s}, {weight: 100}]
`

func TestCanaryLeaderChange(t *testing.T) { testCanarySteps(t, false) }
func TestCanaryManual(t *testing.T)       { testCanarySteps(t, true) }
func testCanarySteps(t *testing.T, manual bool) {
	ss, _ := clusterWithScheme(t, 3, "https")
	s, follower := leader(t, ss)
	post := func(path string, body any) {
		t.Helper()
		if rec := call(t, s, "POST", path, tok, body); rec.Code != 200 {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
	}
	apply := func(body string) { t.Helper(); post("/v1/apply", body) }
	if rec := call(t, s, "POST", "/v1/apply", tok, stagedRoute); rec.Code != 400 {
		t.Fatal("accepted absent Services")
	}
	service := svc + "  ready: {http: /healthz}\n"
	apply(service + "---\n" + strings.Replace(service, "name: s", "name: preview", 1))
	doc := stagedRoute
	if manual {
		doc = strings.ReplaceAll(doc, "{weight:", "{manual: true, weight:")
	}
	apply(doc)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	wait := func(phase string, weight int, clock bool) *spec.Route {
		t.Helper()
		for {
			o := s.store.Get(spec.KindRoute, "split")
			if o == nil {
				t.Fatal("lost Route")
			}
			r, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](o)
			if err != nil {
				t.Fatal(err)
			}
			if w, p := spec.CanaryTraffic(r); w == weight && p == phase && (!clock || !r.Status.Since.IsZero()) {
				return r
			}
			if ctx.Err() != nil {
				t.Fatalf("want %d %s, got %+v", weight, phase, r.Status)
			}
			s.store.Wait(ctx, o.Version, spec.KindRoute)
		}
	}
	if manual {
		wait("gated", 0, false)
	} else {
		wait("waiting", 0, false)
	}
	beat := func() {
		post("/v1/nodes/n1/heartbeat", node.Heartbeat{Status: spec.NodeStatus{IP: "10.0.0.1", Address: "n1:4650", Runtimes: []string{"exec"}}})
	}
	beat()
	var updates []node.StatusUpdate
	for {
		objs, idx := s.store.List(spec.KindInstance, nil)
		if len(objs) == 2 {
			for _, o := range objs {
				updates = append(updates, node.StatusUpdate{Name: o.Name, UID: o.UID, Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, ReadySince: time.Now().UTC()}})
			}
			break
		}
		if ctx.Err() != nil {
			t.Fatal("no placements")
		}
		s.store.Wait(ctx, idx, spec.KindInstance)
	}
	// Placement proves the controller has initialized the term. A beat
	// before its first tick can be replaced by the election grace stamp.
	beat()
	post("/v1/nodes/n1/status", updates)
	if manual {
		gate := func(current, next int) *spec.Route {
			t.Helper()
			for {
				o := s.store.Get(spec.KindRoute, "split")
				r, _ := spec.Decode[spec.RouteSpec, spec.RouteStatus](o)
				if r.Status.Weight != current || r.Status.Phase != "gated" || ctx.Err() != nil {
					t.Fatalf("unexpected gate %+v", r.Status)
				}
				if r.Status.Awaiting == next {
					return r
				}
				s.store.Wait(ctx, r.Version, spec.KindRoute)
			}
		}
		promote := func(v uint64, w, code int) {
			t.Helper()
			rec := call(t, s, "POST", fmt.Sprintf("/v1/routes/split/promote/%d/%d", v, w), tok, nil)
			if rec.Code != code {
				t.Fatalf("%d: %d %s", w, rec.Code, rec.Body)
			}
		}
		first := gate(0, 5)
		// Service status commits after the gate in the same tick. An
		// approval racing that write correctly fails its read-set check.
		for _, name := range []string{"s", "preview"} {
			for {
				o := s.store.Get(spec.KindService, name)
				svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
				if err != nil || ctx.Err() != nil {
					t.Fatalf("waiting for service %s: %v", name, err)
				}
				if spec.RolloutReady(svc) {
					break
				}
				s.store.Wait(ctx, o.Version, spec.KindService)
			}
		}
		promote(first.Version, 0, 400)
		promote(first.Version, 25, 409)
		promote(first.Version+1, 5, 409)
		credential, err := PromoterToken(tok, "release", "split", first.Version, 5, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		path := fmt.Sprintf("https://example.com/v1/routes/split/promote/%d/5", first.Version)
		if rec := call(t, follower, "POST", path, credential, nil); rec.Code != 200 {
			t.Fatalf("forwarded promotion: %d", rec.Code)
		}
		if rec := call(t, s, "POST", path, credential, nil); rec.Code != 409 {
			t.Fatalf("replayed promotion: %d", rec.Code)
		}
		observing := wait("gated", 5, true)
		promote(observing.Version, 25, 409)
		second := gate(5, 25)
		if second.Updated.Sub(observing.Status.Since) < time.Second {
			t.Fatal("offered before observation")
		}
		delete(ss, s.cfg.ID)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s, _ = leader(t, ss)
		promote(second.Version, 25, 409)
		for {
			r := wait("gated", 5, false)
			if r.Status.Awaiting == 0 && r.Status.Since.IsZero() {
				break
			}
			if ctx.Err() != nil {
				t.Fatal("gate not withdrawn")
			}
			s.store.Wait(ctx, r.Version, spec.KindRoute)
		}
		beat()
		fresh := gate(5, 25)
		if fresh.Status.GateTerm == second.Status.GateTerm {
			t.Fatal("reused previous term")
		}
		promote(second.Version, 25, 409)
		promote(fresh.Version, 25, 200)
		last := gate(25, 100)
		promote(fresh.Version, 100, 409)
		promote(last.Version, 100, 200)
		wait("promoted", 100, false)
		promote(last.Version, 100, 409)
		events, _ := s.store.ClusterEvents()
		counts := map[string]int{}
		for _, e := range events {
			if e.Object == "Route/split" {
				counts[e.Type]++
				want := ""
				if e.Type == "canaryApproved" && counts[e.Type] == 1 {
					want = "release"
				}
				if e.Approver != want {
					t.Fatalf("wrong approver on %s", e.Type)
				}
			}
		}
		if counts["canaryApprovalNeeded"] != 4 || counts["canaryApproved"] != 3 || counts["canaryPromoted"] != 1 {
			t.Fatal(counts)
		}
		return
	}
	first := wait("observing", 5, true)
	delete(ss, s.cfg.ID)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, follower = leader(t, ss)
	wait("observing", 5, false)
	// The election grace heartbeat can't start an observation clock.
	for {
		o := s.store.Get(spec.KindRoute, "split")
		r, _ := spec.Decode[spec.RouteSpec, spec.RouteStatus](o)
		if r.Status.Weight != 5 || ctx.Err() != nil {
			t.Fatalf("lost step: %+v", r.Status)
		}
		if r.Status.Since.IsZero() {
			break
		}
		s.store.Wait(ctx, o.Version, spec.KindRoute)
	}
	beat()
	again := wait("observing", 5, true)
	if !again.Status.Since.After(first.Status.Since) || again.Status.Canary != first.Status.Canary {
		t.Fatal("didn't resume the pinned step with a fresh clock")
	}
	second := wait("observing", 25, true)
	if second.Status.Since.Sub(again.Status.Since) < time.Second {
		t.Fatal("advanced early")
	}
	promoted := wait("promoted", 100, false)
	if promoted.Updated.Sub(second.Status.Since) < time.Second {
		t.Fatal("promoted early")
	}
	check := checkPromotedCanary(t, s, follower, promoted)
	// A spec write changes the Node version but not the running backends.
	post("/v1/nodes/n1/spec", spec.NodeSpec{Unschedulable: true})
	check(false)
	beat()
	check(true)
	for i, u := range updates {
		if s.store.Get(spec.KindInstance, u.Name).Owner == "Service/s" {
			updates[i].Status.Ready = false
		}
	}
	post("/v1/nodes/n1/status", updates)
	for {
		r := wait("promoted", 100, false)
		if r.Status.Reason != "" {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("primary loss did not hold the canary")
		}
		s.store.Wait(ctx, r.Version, spec.KindRoute)
	}
	check(false)
	for i := range updates {
		updates[i].Status.Ready = false
	}
	post("/v1/nodes/n1/status", updates)
	wait("rolledBack", 0, false)
	apply(stagedRoute)
	apply(strings.Replace(stagedRoute, "spec:", "labels: {group: blue}\nspec:", 1))
	wait("rolledBack", 0, false)
	events, _ := s.store.ClusterEvents()
	var got []string
	for _, e := range events {
		if e.Object == "Route/split" && strings.HasPrefix(e.Type, "canary") {
			got = append(got, e.Type)
		}
	}
	if !slices.Equal(got, []string{"canaryStep", "canaryStep", "canaryPromoted", "canaryRolledBack"}) {
		t.Fatal(got)
	}
	apply("kind: Route\nname: split\nspec: {service: s, host: web.example.com, port: http}")
	post("/v1/objects/Route/split/rollback", nil)
	wait("inactive", 0, false)
	if rec := call(t, s, "GET", fmt.Sprintf("/v1/canary/split/%d/%d", promoted.UID, promoted.Generation), tok, nil); rec.Code != 409 {
		t.Fatalf("old generation after restore: %d", rec.Code)
	}
}

func TestCanaryMixedSteps(t *testing.T) {
	now := time.Now().UTC()
	v := &ctrl.View{Now: now, LeaderTerm: 4}
	r := &spec.Route{Status: spec.RouteStatus{Phase: "gated"}}
	r.Spec.CanarySteps = []spec.CanaryStep{{Weight: 5, Observe: spec.Duration(time.Minute)}, {Weight: 100, Manual: true}}
	primary, canary := canarySample{ready: true, backends: "stable"}, canarySample{ready: true, backends: "next"}
	s := &Server{}
	tick := func() { r.Status = s.advanceCanary(v, r, primary, canary, true) }
	tick()
	tick()
	if r.Status.Weight != 5 || r.Status.Awaiting != 0 {
		t.Fatal(r.Status)
	}
	v.Now = now.Add(time.Minute)
	tick()
	if r.Status.Weight != 5 || r.Status.Awaiting != 100 {
		t.Fatal(r.Status)
	}
	primary.ready = false
	tick()
	if r.Status.Awaiting != 0 || r.Status.Weight != 5 || !r.Status.Since.IsZero() {
		t.Fatal(r.Status)
	}
	primary.ready = true
	tick()
	if r.Status.Awaiting != 0 {
		t.Fatal("lost observation window")
	}
	v.Now = v.Now.Add(time.Minute)
	tick()
	if r.Status.Awaiting != 100 {
		t.Fatal(r.Status)
	}
	canary.ready = false
	tick()
	if r.Status.Awaiting != 0 || r.Status.Weight != 0 || r.Status.Phase != "rolledBack" {
		t.Fatal(r.Status)
	}
}
func TestCanaryReadSet(t *testing.T) {
	for _, change := range []string{"instance", "node", "service", "new member", "recreated", "recovered"} {
		t.Run(change, func(t *testing.T) {
			st := store.New()
			s := &Server{store: st}
			write := func(ops ...store.Op) {
				t.Helper()
				if err := guardWrite(st, ops...); err != nil {
					t.Fatal(err)
				}
			}
			n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "a"}, Status: spec.NodeStatus{IP: "10.0.0.1", Ready: true}}
			write(store.Put(n.Object()))
			var svc *spec.Service
			var in *spec.Instance
			for _, name := range []string{"s", "preview"} {
				svc = &spec.Service{Meta: spec.Meta{Kind: spec.KindService, Name: name}}
				svc.Spec.Ports = []spec.Port{{Name: "http"}}
				svc.Spec.Ready = &spec.Probe{TCP: true}
				in = &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: name + "-1", Owner: svc.Ref()}, Spec: spec.InstanceSpec{Generation: 1, Desired: spec.DesiredRun, Node: "a", Ports: map[string]int{"http": 20000}}, Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, ReadySince: time.Unix(1, 0)}}
				write(store.Put(svc.Object()), store.Put(in.Object()))
			}
			objs, err := spec.ParseYAML([]byte(stagedRoute))
			if err != nil {
				t.Fatal(err)
			}
			ops := []store.Op{store.Put(objs[0])}
			if err := s.armCanaries(ops); err != nil {
				t.Fatal(err)
			}
			write(ops...)
			plan := func() *store.Batch {
				v, errs := ctrl.Load(st)
				if len(errs) != 0 {
					t.Fatal(errs)
				}
				v.Now = time.Now().UTC()
				return s.canaryBatch(v, v.Routes["split"], 0)
			}
			b := plan()
			if b == nil || b.BeforeAppend() != nil {
				t.Fatal("not ready")
			}
			write(b.Ops...)
			b = plan()
			if b == nil {
				t.Fatal("no clock")
			}
			write(b.Ops...)
			v, _ := ctrl.Load(st)
			v.Now = time.Now().UTC().Add(time.Minute)
			b = s.canaryBatch(v, v.Routes["split"], 0)
			if b == nil || b.BeforeAppend() != nil {
				t.Fatal("no second step")
			}
			switch change {
			case "instance":
				in.Status.ReadySince = time.Now().UTC()
				write(store.Put(in.Object()))
			case "node":
				n.Spec.Drain = true
				write(store.Put(n.Object()))
			case "service":
				svc.Spec.Run.Exec = "new"
				write(store.Put(svc.Object()))
			case "new member":
				in.Name = "extra"
				write(store.Put(in.Object()))
			case "recreated":
				write(store.Delete(svc.Kind, svc.Name))
				write(store.Put(svc.Object()))
			case "recovered":
				reset := &store.Batch{}
				if err := resetRecoveryStatus(st, reset); err != nil {
					t.Fatal(err)
				}
				write(reset.Ops...)
			}
			if err := b.BeforeAppend(); !errors.Is(err, store.ErrConflict) {
				t.Fatalf("stale step allowed: %v", err)
			}
			next := plan()
			if change == "recovered" {
				if next != nil {
					t.Fatal("rearmed recovered plan")
				}
				return
			}
			if next == nil || next.BeforeAppend() != nil {
				t.Fatal("expected rollback")
			}
			write(next.Ops...)
			r, _ := spec.Decode[spec.RouteSpec, spec.RouteStatus](st.Get(spec.KindRoute, "split"))
			if r.Status.Phase != "rolledBack" || r.Status.Weight != 0 || plan() != nil {
				t.Fatalf("not settled: %+v", r.Status)
			}
		})
	}
}
