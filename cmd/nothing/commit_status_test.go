package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func statusFixture() *spec.WorkflowRun {
	return &spec.WorkflowRun{
		Meta: spec.Meta{Kind: spec.KindRun, Name: "build-7", Owner: "Workflow/build", UID: 41, Version: 68},
		Spec: spec.WorkflowRunSpec{
			Workflow: "build", Generation: 2, Number: 7, Inputs: spec.StringMap{"ref": hookTestSHA, "other": "private"},
			Jobs: map[string]spec.WorkflowJob{"test": {}, "cleanup": {}},
		},
		Status: spec.WorkflowRunStatus{
			Phase: spec.RunSucceeded, Finished: time.Unix(12345, 0), Message: "private",
			Jobs: map[string]*spec.RunJobStatus{"test": {Phase: spec.JobSucceeded, Outputs: spec.StringMap{"result": "private"}}, "cleanup": {Phase: spec.JobSkipped}},
		},
	}
}

func TestCommitStatusMapping(t *testing.T) {
	for phase, want := range map[string]string{spec.RunFailed: "failure", spec.RunPending: "pending", spec.RunRunning: "pending", spec.RunCancelled: "error", spec.RunSucceeded: "success"} {
		r := statusFixture()
		r.Status.Phase = phase
		if !r.Status.Done() {
			r.Status.Finished = time.Time{}
			r.Status.Jobs = nil
		}
		s, err := runCommitStatus(r, "test")
		if err != nil || s.State != want || s.Description != "build-7: "+phase || s.Context != "nothing/build/test" {
			t.Errorf("%s: %+v, %v", phase, s, err)
		}
	}
	if s, err := runCommitStatus(statusFixture(), "cleanup"); err != nil || s.State != "error" || !strings.Contains(s.Description, "skipped") {
		t.Fatal("skipped job", s, err)
	}
}

func TestCommitStatus(t *testing.T) {
	const token = "github_pat_fixture"
	for _, k := range []string{"NOTHING_TOKEN", "NOTHING_RUN_TOKEN", "NOTHING_PREVIEW_TOKEN", "NOTHING_HOOK_SECRET", "NOTHING_GITHUB_STATUS_TOKEN", "NOTHING_GITHUB_PR_TOKEN"} {
		t.Setenv(k, "")
	}
	args := []string{"-repo", "org/app", "-workflow", "build", "-require", "test", "-sha", hookTestSHA}
	data, err := json.Marshal(statusFixture().Object())
	if err != nil {
		t.Fatal(err)
	}
	calls, code := 0, 201
	const good = `{"id":7,"state":"success","context":"nothing/build/test","description":"build-7: succeeded"}`
	reply := good
	transport := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "POST" || r.URL.String() != "https://api.github.com/repos/org/app/statuses/"+hookTestSHA || r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("Content-Type") != "application/json" {
			t.Error("wrong request")
		}
		b, err := io.ReadAll(r.Body)
		if err != nil || string(b) != `{"state":"success","context":"nothing/build/test","description":"build-7: succeeded"}` {
			t.Error("unexpected outgoing status fields")
		}
		w.Header().Set("Location", "https://api.github.com/other")
		w.WriteHeader(code)
		io.WriteString(w, reply)
	})}
	var out bytes.Buffer
	run := func(input []byte, flags []string) error {
		out.Reset()
		err := commitStatus(t.Context(), bytes.NewReader(input), &out, flags, transport)
		for _, s := range []string{token, "private"} {
			if strings.Contains(out.String()+fmt.Sprint(err), s) {
				t.Fatal("leaked data")
			}
		}
		return err
	}
	if err := run(data, args); err != nil {
		t.Fatal(err)
	}
	var p statusPlan
	if err := json.Unmarshal(out.Bytes(), &p); err != nil || len(p.Approval) != 64 || p.Repo != "org/app" || p.SHA != hookTestSHA || p.Version != 68 || p.UID != 41 || p.Generation != 2 || p.Status.State != "success" {
		t.Fatal("bad preview", err)
	}
	approved := append(args, "-approve", p.Approval)
	if run(data, approved) == nil {
		t.Fatal("missing credential")
	}
	t.Setenv("NOTHING_GITHUB_STATUS_TOKEN", token)
	for _, k := range []string{"NOTHING_TOKEN", "NOTHING_RUN_TOKEN", "NOTHING_PREVIEW_TOKEN", "NOTHING_HOOK_SECRET", "NOTHING_GITHUB_PR_TOKEN"} {
		t.Setenv(k, "other")
		if run(data, approved) == nil {
			t.Fatal("mixed credentials", k)
		}
		t.Setenv(k, "")
	}
	for i, replacement := range map[int]string{1: "org/other", 5: "cleanup"} {
		a := append([]string(nil), approved...)
		a[i] = replacement
		if run(data, a) == nil {
			t.Fatal("approval accepted after argument change")
		}
	}
	if run(bytes.ReplaceAll(data, []byte(`"version":68`), []byte(`"version":69`)), approved) == nil || run(data, append(args, "-approve", "")) == nil || calls != 0 {
		t.Fatal("unexpected approval or post")
	}
	if err := run(data, approved); err != nil || calls != 1 || !strings.HasPrefix(out.String(), "posted org/app ") {
		t.Fatalf("post: %v, calls %d", err, calls)
	}
	for _, tc := range []struct {
		code  int
		reply string
	}{{307, good}, {403, "private"}, {200, good}, {201, "private"}, {201, strings.Replace(good, "success", "failure", 1)}, {201, strings.Repeat(" ", 65536) + good}} {
		code, reply = tc.code, tc.reply
		calls = 0
		if err := run(data, approved); err == nil || calls != 1 || out.Len() != 0 {
			t.Fatalf("HTTP %d: %v, calls %d", code, err, calls)
		}
	}
}

func TestCommitStatusRefusals(t *testing.T) {
	args := []string{"-repo", "org/app", "-workflow", "build", "-require", "test", "-sha", hookTestSHA}
	check := func(data []byte, flags []string) {
		t.Helper()
		if err := commitStatus(t.Context(), bytes.NewReader(data), io.Discard, flags, nil); err == nil {
			t.Fatal("accepted invalid input")
		}
	}
	for i, change := range []func(*spec.WorkflowRun){
		func(r *spec.WorkflowRun) { r.Owner = "Workflow/other" }, func(r *spec.WorkflowRun) { r.Kind = "Job" }, func(r *spec.WorkflowRun) { r.UID = 0 },
		func(r *spec.WorkflowRun) { r.Name = "build-8" }, func(r *spec.WorkflowRun) { r.Spec.Inputs["ref"] = "main" }, func(r *spec.WorkflowRun) { r.Spec.Cancel = true },
		func(r *spec.WorkflowRun) { r.Status.Phase = "unknown" }, func(r *spec.WorkflowRun) { r.Status.Finished = time.Time{} }, func(r *spec.WorkflowRun) { r.Status.Jobs["test"] = nil },
		func(r *spec.WorkflowRun) { r.Status.Jobs["test"].Phase = spec.JobFailed }, func(r *spec.WorkflowRun) { r.Spec.Jobs["test"] = spec.WorkflowJob{Wait: "approval"} },
	} {
		r := statusFixture()
		change(r)
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(i, err)
		}
		check(b, args)
	}
	data, _ := json.Marshal(statusFixture())
	for _, repo := range []string{"org/..", "org/.", "a/b/c", "a/b?x"} {
		a := append([]string(nil), args...)
		a[1] = repo
		check(data, a)
	}
	check(append(data, data...), args)
	check(append(data, bytes.Repeat([]byte(" "), 8<<20)...), args)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if commitStatus(ctx, bytes.NewReader(data), io.Discard, args, nil) == nil {
		t.Fatal("ignored cancellation")
	}
}
