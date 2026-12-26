package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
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
	signature := base64.StdEncoding.EncodeToString(make([]byte, 64))
	calls := 0
	tamper := false
	transport := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var p server.StageRequest
		if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&p) != nil || p.Run != "build-3" || p.Commit != sha || p.Action != "attach" || p.Route != "web" || p.Host != "files.example.com" || strings.Join(p.Ingress, ",") != "a,b" {
			t.Fatal("unexpected request")
		}
		if p.Signature != signature {
			t.Fatal("missing signature")
		}
		plan := server.StagePlan{StageRequest: p, RunUID: 12, WorkflowGeneration: 3, Primary: "primary", PrimaryRevision: spec.ServiceRevision{UID: 4, Generation: 7}, Current: api.CanaryRevision{Name: "web", UID: 8, Generation: 1}, Candidate: "ci-web-12", CandidateUID: 22, SHA256: strings.Repeat("d", 64)}
		plan.Approval = approval
		plan.Deployment = plan.StageRequest.Deployment()
		want := server.StagePath
		if p.Approval != "" {
			want += "/" + plan.Deployment
		}
		if plan.Deployment == "" || r.URL.Path != want {
			t.Fatal("bad deployment path")
		}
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
		args := []string{"attach", "-run", "build-3", "-commit", sha, "-route", "web", "-host", "files.example.com", "-signature", signature}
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

func TestStageStatement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.zgap")
	if err := os.WriteFile(path, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("b", 40)
	args := []string{"statement", "-run", "build-7", "-commit", sha, "-route", "web", "-host", "files.example.com", "-uid", "12", "-generation", "3"}
	var out bytes.Buffer
	if err := stageCmd(t.Context(), &out, append(args, path), nil); err != nil {
		t.Fatal(err)
	}
	want := "nothing stage v1\nrun build-7\nuid 12\nworkflowGeneration 3\ncommit " + sha + "\nsha256 ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\nhost files.example.com\nroute web\n"
	if out.String() != want {
		t.Fatal("wrong statement", out.String())
	}
	if err := os.Symlink(path, path+".link"); err != nil {
		t.Fatal(err)
	}
	for _, extra := range [][]string{{path + ".link"}, {dir}, {"-uid", "0", path}, {"-approve", "x", path}, {"-signature", "x", path}} {
		out.Reset()
		if stageCmd(t.Context(), &out, append(args, extra...), nil) == nil || out.Len() != 0 {
			t.Fatal("accepted invalid signing input")
		}
	}
}
