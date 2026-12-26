package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestPreemptRaft(t *testing.T) {
	const id = "s1:4650"
	const path = "https://example.com" + PreemptPath
	s, err := New(Config{ID: id, Peers: []string{id}, Dir: t.TempDir(), Token: tok, Scheme: "https", HTTP: &http.Client{Transport: &mem{}}, Tick: 30 * time.Millisecond, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	leader(t, map[string]*Server{id: s})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	post := func(path string, body any) {
		t.Helper()
		if w := call(t, s, "POST", path, tok, body); w.Code != 200 {
			t.Fatal(path, w.Code, w.Body)
		}
	}
	beat := func() {
		post("/v1/nodes/n1/heartbeat", node.Heartbeat{Status: spec.NodeStatus{Runtimes: []string{"exec"}, CPU: 2000}})
	}
	beat()
	post("/v1/apply", svc+"  replicas: 2\n  priorityClass: low\n  preemptible: true\n  minAvailable: 1\n  resources: {cpu: 1000}\n")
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
			t.Fatal("waiting for low priority placements")
		}
		s.store.Wait(ctx, idx, spec.KindInstance)
	}
	beat()
	post("/v1/nodes/n1/status", updates)
	post("/v1/apply", strings.Replace(svc, "name: s", "name: web", 1)+"  priorityClass: high\n  resources: {cpu: 1000}\n")
	for {
		idx := s.store.KindIndex(spec.KindService)
		v, _ := ctrl.Load(s.store)
		if spec.RolloutReady(v.Services["s"]) && v.Services["web"].Status.Message != "" {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("waiting for deficit")
		}
		s.store.Wait(ctx, idx, spec.KindService)
	}
	p := PreemptRequest{Service: "web", Instance: updates[0].Name}
	for _, tc := range []struct {
		path, auth string
		body       any
		code       int
	}{{PreemptPath, tok, p, 403}, {path, RunToken(tok, "build"), p, 401}, {path, tok, strings.Repeat(" ", 4097) + "{}", 400}, {path + "?approve=1", tok, p, 400}} {
		if w := call(t, s, "POST", tc.path, tc.auth, tc.body); w.Code != tc.code {
			t.Fatal(w.Code, w.Body)
		}
	}
	request := func(p PreemptRequest, code int) PreemptResult {
		t.Helper()
		w := call(t, s, "POST", path, tok, p)
		var result PreemptResult
		if w.Code != code || code == 200 && json.Unmarshal(w.Body.Bytes(), &result) != nil {
			t.Fatal(w.Code, w.Body)
		}
		return result
	}
	before := s.store.Index()
	preview := request(p, 200)
	if preview.Requested || preview.UID != updates[0].UID || preview.Instance != p.Instance || preview.Remaining != 1 || ApprovalExpiry(preview.Approval) <= time.Now().Unix() || s.store.Index() != before {
		t.Fatal("unexpected preview", preview)
	}
	p.Approval = preview.Approval
	changed := p
	changed.Instance = updates[1].Name
	request(changed, 409)
	_, stale, err := s.preemptionBatch(p)
	if err != nil {
		t.Fatal(err)
	}
	updates[1].Status.Restarts++
	post("/v1/nodes/n1/status", updates[1:])
	if _, err := s.apply(ctx, stale); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("accepted stale append: %v", err)
	}
	request(p, 409)
	staleView, _ := ctrl.Load(s.store)
	s.controllerClock(staleView)
	staleView.Nodes["n1"].Spec.Drain = true
	controllerOps(staleView)
	if len(staleView.DisruptionServices) != 1 || s.checkPlacement(staleView) != nil {
		t.Fatal("missing disruption guard")
	}
	p.Approval = ""
	p.Approval = request(p, 200).Approval
	if !request(p, 200).Requested {
		t.Fatal("stop not requested")
	}
	if !errors.Is(s.checkPlacement(staleView), store.ErrConflict) {
		t.Fatal("could spend the same budget twice")
	}
	request(p, 409)
	v, _ := ctrl.Load(s.store)
	in := v.Instances[p.Instance]
	if in.Spec.Desired != spec.DesiredStop || in.Spec.Reason != "preempted for Service/web" || !in.Status.Ready || v.Services["s"].Status.Ready != 1 || len(v.Instances) != 2 {
		t.Fatal("expected one stop without a status report or early placement")
	}
	events, _ := s.store.ClusterEvents()
	for _, e := range events {
		if e.Type == "preemptionRequested" && e.Object == in.Ref() && e.UID == in.UID {
			return
		}
	}
	t.Fatal("missing preemption event")
}
