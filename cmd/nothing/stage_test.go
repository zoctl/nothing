package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func TestStageCommand(t *testing.T) {
	var out bytes.Buffer
	sha := strings.Repeat("b", 40)
	approval := "2000000000." + strings.Repeat("c", 64)
	calls := 0
	tamper := false
	transport := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var p server.StageRequest
		if r.Method != "POST" || r.URL.Path != server.StagePath || json.NewDecoder(r.Body).Decode(&p) != nil || p.Run != "build-3" || p.Commit != sha || p.Action != "attach" || p.Route != "web" || p.Host != "files.example.com" || strings.Join(p.Ingress, ",") != "a,b" {
			t.Fatal("unexpected request")
		}
		plan := server.StagePlan{StageRequest: p, RunUID: 12, WorkflowGeneration: 3, Primary: "primary", PrimaryRevision: spec.ServiceRevision{UID: 4, Generation: 7}, Current: api.CanaryRevision{Name: "web", UID: 8, Generation: 1}, Candidate: "ci-web-12", CandidateUID: 22, SHA256: strings.Repeat("d", 64)}
		plan.Approval = approval
		svc, err := plan.CandidateService()
		if err != nil {
			t.Fatal(err)
		}
		plan.ServiceSpec = svc.Spec
		plan.CanarySteps, plan.CanaryMetrics = plan.Traffic()
		if p.Approval == approval {
			plan.Applied = true
			plan.Check = "web/8/2"
		}
		if tamper {
			plan.CanarySteps[1].Manual = false
		}
		json.NewEncoder(w).Encode(plan)
	})}
	c := &api.Client{HTTP: &http.Client{Transport: transport}, Addrs: []string{"https://cluster.example.com"}, Token: "fixture"}
	run := func(extra ...string) error {
		out.Reset()
		args := []string{"attach", "-run", "build-3", "-commit", sha, "-route", "web", "-host", "files.example.com"}
		return stageCmd(t.Context(), &out, append(args, extra...), func(string) (*api.Client, error) { return c, nil })
	}
	if run() == nil || run("-ingress", "a,a") == nil || run("-ingress", "a,b", "-approve", "") == nil || calls != 0 {
		t.Fatal("accepted invalid flags")
	}
	if err := run("-ingress", "a,b"); err != nil || !strings.Contains(out.String(), approval) {
		t.Fatal("preview", err)
	}
	if err := run("-ingress", "a,b", "-approve", approval); err != nil || !strings.Contains(out.String(), "web/8/2") {
		t.Fatal("attach", err)
	}
	tamper = true
	if run("-ingress", "a,b") == nil || out.Len() != 0 || calls != 3 {
		t.Fatal("accepted missing promotion gate")
	}
}
