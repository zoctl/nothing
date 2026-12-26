package server

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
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

func TestStageVariant(t *testing.T) {
	p, _ := stageFixture()
	p.Workflow, p.Run, p.Migration = "build-prod", "build-prod-7", "migrate"
	p.Jobs = []string{"clone", "verify", "compile", "pack", "save"}
	digest := strings.Repeat("d", 64)
	fixture := func() *spec.WorkflowRun {
		_, r := stageFixture()
		r.Name, r.UID, r.Owner, r.Spec.Workflow = p.Run, 10, "Workflow/build-prod", p.Workflow
		for _, name := range []string{"clone", "verify", "compile", "pack", "save", "migrate"} {
			r.Spec.Jobs[name] = spec.WorkflowJob{}
			r.Status.Jobs[name] = &spec.RunJobStatus{Phase: spec.JobSucceeded}
		}
		// Leave the default package job in place with a different digest.
		r.Status.Jobs["pack"].Outputs = spec.StringMap{"sha256": digest}
		return r
	}
	plan, err := buildCandidate(p, fixture().Object())
	if err != nil || plan.SHA256 != digest || plan.Workflow != p.Workflow || plan.Migration != p.Migration {
		t.Fatal("wrong variant", plan, err)
	}
	if _, err := plan.CandidateService(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*spec.WorkflowRun){
		"owner":             func(r *spec.WorkflowRun) { r.Owner = "Workflow/build" },
		"workflow":          func(r *spec.WorkflowRun) { r.Spec.Workflow = "build" },
		"number":            func(r *spec.WorkflowRun) { r.Spec.Number++ },
		"missing archive":   func(r *spec.WorkflowRun) { delete(r.Spec.Jobs, "save") },
		"skipped test":      func(r *spec.WorkflowRun) { r.Status.Jobs["verify"].Phase = spec.JobSkipped },
		"missing digest":    func(r *spec.WorkflowRun) { r.Status.Jobs["pack"].Outputs = nil },
		"zero digest":       func(r *spec.WorkflowRun) { r.Status.Jobs["pack"].Outputs["sha256"] = strings.Repeat("0", 64) },
		"missing migration": func(r *spec.WorkflowRun) { delete(r.Spec.Jobs, "migrate") },
		"missing status":    func(r *spec.WorkflowRun) { delete(r.Status.Jobs, "migrate") },
		"wait migration":    func(r *spec.WorkflowRun) { r.Spec.Jobs["migrate"] = spec.WorkflowJob{Wait: "1m"} },
		"skipped migration": func(r *spec.WorkflowRun) { r.Status.Jobs["migrate"].Phase = spec.JobSkipped },
		"failed migration":  func(r *spec.WorkflowRun) { r.Status.Jobs["migrate"].Phase = spec.JobFailed },
	} {
		r := fixture()
		change(r)
		if _, err := buildCandidate(p, r.Object()); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestStageApproval(t *testing.T) {
	t.Run("unsigned", func(t *testing.T) { checkStageApproval(t, nil, nil) })
	t.Run("signed", func(t *testing.T) {
		pub, key, err := ed25519.GenerateKey(nil)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.MarshalPKIXPublicKey(pub)
		if err != nil {
			t.Fatal(err)
		}
		checkStageApproval(t, &StageSigner{PublicKey: base64.StdEncoding.EncodeToString(der)}, key)
	})
}

func checkStageApproval(t *testing.T, signer *StageSigner, key ed25519.PrivateKey) {
	ss, _ := testServers(t, 3, "https", Config{StageSigner: signer, Audit: true})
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
	deadline := spec.Duration(30 * time.Minute)
	p.ProgressDeadline = &deadline
	request(p, 400)
	p.ProgressDeadline = nil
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
	r.Spec.Jobs["migrate"] = spec.WorkflowJob{}
	r.Status.Jobs["migrate"] = &spec.RunJobStatus{Phase: spec.JobSucceeded}
	put(r.Object())
	waitServiceStatus(t, s, "primary")
	bad := p
	bad.Signature = "invalid"
	request(bad, 400)
	bad.Signature = base64.StdEncoding.EncodeToString(make([]byte, ed25519.SignatureSize))
	request(bad, 409)
	if signer != nil {
		request(p, 409)
		build, err := buildCandidate(p, s.store.Get(spec.KindRun, p.Run))
		if err != nil {
			t.Fatal(err)
		}
		p.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(key, build.Statement()))
		build.Signature = p.Signature
		for _, change := range []func(*StagePlan){
			func(b *StagePlan) { b.Run = "build-8" },
			func(b *StagePlan) { b.RunUID++ },
			func(b *StagePlan) { b.WorkflowGeneration++ },
			func(b *StagePlan) { b.Commit = strings.Repeat("a", 40) },
			func(b *StagePlan) { b.SHA256 = strings.Repeat("e", 64) },
			func(b *StagePlan) { b.Host = "other.example.com" },
			func(b *StagePlan) { b.Route = "other" },
		} {
			modified := build
			change(&modified)
			if signer.verify(modified) == nil {
				t.Fatal("signature survived changed statement")
			}
		}
	}
	plan := request(p, 200)
	if plan.Applied || plan.CandidateUID != 0 || plan.RunUID == 0 || s.store.Get(spec.KindService, plan.Candidate) != nil || ApprovalExpiry(plan.Approval) <= time.Now().Unix() {
		t.Fatal("unexpected preview")
	}
	p.Approval = plan.Approval
	changed := p
	changed.Host = "other.example.com"
	request(changed, 409)
	term := s.raft.ReadyTerm()
	// Even explicit defaults must be bound. Omitting any one option still
	// selects a successful build with the same digest and Service.
	variant := p
	variant.Approval, variant.Workflow, variant.Migration = "", "build", "migrate"
	variant.Jobs = []string{"checkout", "test", "build", "package", "archive"}
	if signer != nil {
		request(variant, 409) // v1 signature
		build := plan
		build.StageRequest = variant
		variant.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(key, build.Statement()))
	}
	reviewed := request(variant, 200)
	variant.Approval = reviewed.Approval
	if _, _, err := s.stageBatch(variant, term); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*StageRequest){
		func(v *StageRequest) { v.Workflow = "" },
		func(v *StageRequest) { v.Jobs = nil },
		func(v *StageRequest) { v.Jobs = []string{"test", "checkout", "build", "package", "archive"} },
		func(v *StageRequest) { v.Migration = "" },
	} {
		changed := variant
		change(&changed)
		request(changed, 409)
		if signer != nil {
			modified := reviewed
			modified.StageRequest = changed
			if signer.VerifySignature(modified) == nil || changed.Deployment() == reviewed.Deployment {
				t.Fatal("signature or grant survived changed build selection")
			}
		}
	}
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
	write := func(p StageRequest) StagePlan {
		t.Helper()
		if signer == nil {
			return request(p, 200)
		}
		digest := p.Deployment()
		token, err := StageToken(tok, "release", digest, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		url := path + "/" + digest
		for _, other := range []string{path, path + "/" + strings.Repeat("a", 64), url + "?x=1", "https://example.com/v1/apply", deploymentPath(digest)} {
			if w := call(t, follower, "POST", other, token, p); w.Code != 401 {
				t.Fatal("stage credential escaped scope", w.Code)
			}
		}
		altered := p
		if p.ProgressDeadline != nil {
			altered.ProgressDeadline = nil
			if w := call(t, follower, "POST", url, token, altered); w.Code != 403 {
				t.Fatal("removed deadline from delegated attach", w.Code)
			}
			altered = p
		}
		altered.Host = "other.example.com"
		if w := call(t, follower, "POST", url, token, altered); w.Code != 403 {
			t.Fatal("changed request", w.Code)
		}
		altered = p
		altered.Approval = ""
		if w := call(t, follower, "POST", url, token, altered); w.Code != 403 {
			t.Fatal("unapproved request", w.Code)
		}
		var result StagePlan
		w := call(t, follower, "POST", url, token, p)
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Deployment != digest {
			t.Fatal(w.Code, w.Body)
		}
		if w := call(t, follower, "POST", url, token, p); w.Code != 409 {
			t.Fatal("reused approval", w.Code)
		}
		return result
	}
	prepared := write(p)
	request(p, 409)
	if !prepared.Applied || prepared.CandidateUID == 0 || s.store.Get(spec.KindRoute, p.Route).Generation != 1 {
		t.Fatal("prepare must only create a Service")
	}
	if signer != nil {
		// A deleted Service is absent again, but the old grant must stay spent.
		res, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Delete(spec.KindService, prepared.Candidate)}})
		if err != nil || res.Err() != nil || s.store.Get(spec.KindService, prepared.Candidate) != nil {
			t.Fatal("delete candidate failed", err)
		}
		request(p, 409)
		p.Approval = ""
		p.Approval = request(p, 200).Approval
		prepared = write(p)
	}
	waitServiceStatus(t, s, prepared.Candidate)
	p.Action, p.Ingress = "attach", []string{"edge"}
	short := spec.Duration(4 * time.Minute)
	p.ProgressDeadline = &short
	request(p, 400)
	p.ProgressDeadline = nil
	request(p, 409)
	p.Approval = ""
	if signer != nil {
		unsigned := p
		unsigned.Signature = ""
		request(unsigned, 409)
		p.ProgressDeadline = &deadline
	}
	p.Approval = request(p, 200).Approval
	changed = p
	other := spec.Duration(45 * time.Minute)
	changed.ProgressDeadline = &other
	request(changed, 409)
	changed = p
	changed.Ingress = []string{"other"}
	request(changed, 409)
	start := time.Now()
	attached := write(p)
	request(p, 409)
	rt, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](s.store.Get(spec.KindRoute, p.Route))
	if err != nil || !attached.Applied || attached.Check != fmt.Sprintf("web/%d/2", rt.UID) || rt.Spec.CanaryService != prepared.Candidate || rt.Status.Canary.UID != prepared.CandidateUID || rt.Status.Primary != prepared.PrimaryRevision || rt.Status.Weight != 0 || rt.Spec.CanaryMetrics.Ingress[0] != "edge" || !rt.Spec.CanarySteps[1].Manual {
		t.Fatal("wrong canary pins or gates", err, rt)
	}
	if p.ProgressDeadline == nil {
		if rt.Status.Phase != "verifying" || !rt.Status.Deadline.IsZero() {
			t.Fatal("unexpected deadline", rt.Status)
		}
	} else if rt.Status.Phase != "timed" || rt.Spec.CanaryMetrics.ProgressDeadline != deadline || rt.Status.Deadline.Before(start.Add(deadline.D())) || rt.Status.Deadline.After(time.Now().Add(deadline.D())) {
		t.Fatal("did not arm deadline on approved attach", rt.Status)
	}
	if signer != nil {
		var created, attached bool
		for _, e := range s.store.Audit().Records {
			if e.Actor == "promoter/release" {
				switch e.Object {
				case "Service/" + prepared.Candidate:
					created = true
				case "Route/" + p.Route:
					attached = true
				}
			}
		}
		if !created || !attached {
			t.Fatal("missing promoter audit")
		}
	}
}
