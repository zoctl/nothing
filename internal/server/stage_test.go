package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func stageFixture() (StageRequest, *spec.WorkflowRun) {
	p := StageRequest{Action: "prepare", Run: "build-7", Commit: strings.Repeat("b", 40), Route: "web", Host: "files.example.com"}
	r := &spec.WorkflowRun{
		Meta:   spec.Meta{Kind: spec.KindRun, Name: p.Run, Owner: "Workflow/build"},
		Spec:   spec.WorkflowRunSpec{Workflow: "build", Generation: 3, Number: 7, Inputs: spec.StringMap{"ref": p.Commit}, Workspace: true, Jobs: map[string]spec.WorkflowJob{}},
		Status: spec.WorkflowRunStatus{Phase: spec.RunSucceeded, Finished: time.Now().UTC(), Jobs: map[string]*spec.RunJobStatus{}},
	}
	for _, job := range []string{"checkout", "test", "build", "package", "archive"} {
		r.Spec.Jobs[job] = spec.WorkflowJob{}
		r.Status.Jobs[job] = &spec.RunJobStatus{Phase: spec.JobSucceeded}
	}
	r.Status.Jobs["package"].Outputs = spec.StringMap{"sha256": strings.Repeat("c", 64)}
	return p, r
}

func TestStageRejectsBadBuild(t *testing.T) {
	for i, change := range []func(*spec.WorkflowRun){
		func(r *spec.WorkflowRun) { r.Spec.Inputs["ref"] = "main" },
		func(r *spec.WorkflowRun) { r.Status.Phase = spec.RunFailed },
		func(r *spec.WorkflowRun) { r.Spec.Cancel = true },
		func(r *spec.WorkflowRun) { r.Spec.Workspace = false },
		func(r *spec.WorkflowRun) { r.Owner = "Workflow/other" },
		func(r *spec.WorkflowRun) { delete(r.Status.Jobs, "archive") },
		func(r *spec.WorkflowRun) { r.Spec.Jobs["checkout"] = spec.WorkflowJob{Wait: "approval"} },
		func(r *spec.WorkflowRun) { r.Status.Jobs["test"].Phase = spec.JobSkipped },
		func(r *spec.WorkflowRun) { r.Status.Jobs["package"].Outputs["sha256"] = "../app" },
	} {
		p, r := stageFixture()
		r.UID = 10
		change(r)
		if plan, err := buildCandidate(p, r.Object()); err == nil {
			if _, err := plan.CandidateService(); err == nil {
				t.Errorf("accepted invalid Run %d", i)
			}
		}
	}
}

func TestStageApproval(t *testing.T) {
	ss, _ := clusterWithScheme(t, 3, "https")
	s, follower := leader(t, ss)
	const path = "https://example.com" + StagePath
	p, r := stageFixture()
	for _, tc := range []struct {
		url, key string
		body     any
		code     int
	}{
		{StagePath, tok, p, 403}, {path, RunToken(tok, "build"), p, 401}, {path + "?approve=1", tok, p, 400}, {path, tok, strings.Repeat(" ", 4097) + "{}", 400},
	} {
		if w := call(t, s, "POST", tc.url, tc.key, tc.body); w.Code != tc.code {
			t.Fatal(w.Code, w.Body)
		}
	}
	request := func(p StageRequest, code int) StagePlan {
		t.Helper()
		w := call(t, follower, "POST", path, tok, p)
		var plan StagePlan
		if w.Code != code || code == 200 && json.Unmarshal(w.Body.Bytes(), &plan) != nil {
			t.Fatal(w.Code, w.Body)
		}
		return plan
	}
	request(p, 409)
	results(t, call(t, s, "POST", "/v1/apply", tok, `kind: Service
name: primary
spec:
  ports: [http]
  run: {exec: sleep 10}
  ready: {http: /verify}
---
kind: Workflow
name: build
spec:
  jobs:
    test: {run: {exec: true-command}}
---
kind: Route
name: web
spec:
  host: app.example.com
  port: http
  service: primary
  limits: {backendTimeout: 2s}
`))
	put := func(o *spec.Object) {
		t.Helper()
		res, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Put(o)}})
		if err != nil {
			t.Fatal(err)
		}
		if err = res.Err(); err != nil {
			t.Fatal(err)
		}
	}
	put(r.Object())
	plan := request(p, 200)
	if plan.Applied || plan.CandidateUID != 0 || plan.RunUID == 0 || s.store.Get(spec.KindService, plan.Candidate) != nil || ApprovalExpiry(plan.Approval) <= time.Now().Unix() {
		t.Fatal("unexpected preview")
	}
	p.Approval = plan.Approval
	changed := p
	changed.Host = "other.example.com"
	request(changed, 409)
	term := s.raft.ReadyTerm()
	if _, _, err := s.stageBatch(p, term+1); err == nil {
		t.Fatal("approval survived election")
	}
	_, batch, err := s.stageBatch(p, term)
	if err != nil {
		t.Fatal(err)
	}
	target := s.store.Get(spec.KindRoute, p.Route).Clone()
	target.Labels = map[string]string{"gitset": "prod"}
	put(target)
	if !errors.Is(batch.BeforeAppend(), store.ErrConflict) {
		t.Fatal("ignored concurrent Route update")
	}
	request(p, 409)
	target.Labels = nil
	put(target)
	request(p, 409)
	p.Approval = ""
	p.Approval = request(p, 200).Approval
	prepared := request(p, 200)
	request(p, 409)
	if !prepared.Applied || prepared.CandidateUID == 0 || s.store.Get(spec.KindRoute, p.Route).Generation != 1 {
		t.Fatal("prepare must only create a Service")
	}
	p.Action, p.Ingress = "attach", []string{"edge"}
	request(p, 409)
	p.Approval = ""
	p.Approval = request(p, 200).Approval
	changed = p
	changed.Ingress = []string{"other"}
	request(changed, 409)
	attached := request(p, 200)
	request(p, 409)
	rt, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](s.store.Get(spec.KindRoute, p.Route))
	if err != nil || !attached.Applied || attached.Check != fmt.Sprintf("web/%d/2", rt.UID) || rt.Spec.CanaryService != prepared.Candidate || rt.Status.Canary.UID != prepared.CandidateUID || rt.Status.Primary != prepared.PrimaryRevision || rt.Status.Weight != 0 || rt.Status.Phase != "verifying" || rt.Spec.CanaryMetrics.Ingress[0] != "edge" || !rt.Spec.CanarySteps[1].Manual {
		t.Fatal("wrong canary pins or gates", err, rt)
	}
}
