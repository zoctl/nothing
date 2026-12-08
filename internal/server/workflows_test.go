package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func getRun(t *testing.T, s *Server, name string) *spec.WorkflowRun {
	t.Helper()
	o := s.Store().Get(spec.KindRun, name)
	if o == nil {
		t.Fatalf("no run %s", name)
	}
	r, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func started(t *testing.T, rec *httptest.ResponseRecorder) RunStarted {
	t.Helper()
	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	var out RunStarted
	json.Unmarshal(rec.Body.Bytes(), &out)
	return out
}

// Runs start through the API with their inputs, are held to the
// workflow's concurrency, are cancelled, approved and run again.
func TestWorkflowAPI(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	wf := "kind: Workflow\nname: deploy\nspec:\n  inputs: {ref: main}\n  jobs:\n    build: {run: {exec: 'build ${inputs.ref}'}}\n    ok: {needs: [build], wait: approval}\n    ship: {needs: [ok], run: {exec: ship}}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, wf))

	if rec := call(t, s, "POST", "/v1/workflows/nope/run", tok, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if rec := call(t, s, "POST", "/v1/workflows/deploy/run", tok, RunRequest{Inputs: map[string]string{"nope": "x"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown input: %d %s", rec.Code, rec.Body)
	}
	first := started(t, call(t, s, "POST", "/v1/workflows/deploy/run?input.ref=v1", tok, nil))
	if r := getRun(t, s, first.Run); r.Spec.Inputs["ref"] != "v1" || r.Spec.By != "api" || r.Spec.Jobs["build"].Run.Exec != "build ${inputs.ref}" {
		t.Fatalf("%+v", r.Spec)
	}
	// forbid: one at a time.
	if rec := call(t, s, "POST", "/v1/workflows/deploy/run", tok, nil); rec.Code != http.StatusConflict {
		t.Fatalf("second run: %d %s", rec.Code, rec.Body)
	}

	if rec := call(t, s, "POST", "/v1/runs/"+first.Run+"/approve?job=build", tok, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("approve a job that doesn't wait: %d", rec.Code)
	}
	if rec := call(t, s, "POST", "/v1/runs/"+first.Run+"/approve?job=ok", tok, nil); rec.Code != 200 {
		t.Fatalf("approve: %d %s", rec.Code, rec.Body)
	}
	if r := getRun(t, s, first.Run); len(r.Spec.Approved) != 1 || r.Spec.Approved[0] != "ok" {
		t.Fatalf("%+v", r.Spec.Approved)
	}
	if rec := call(t, s, "POST", "/v1/runs/"+first.Run+"/cancel", tok, nil); rec.Code != 200 {
		t.Fatalf("cancel: %d %s", rec.Code, rec.Body)
	}
	// No node: the build never starts, and the cancel ends the run.
	deadline := time.Now().Add(5 * time.Second)
	for !getRun(t, s, first.Run).Status.Done() {
		if time.Now().After(deadline) {
			t.Fatalf("%+v", getRun(t, s, first.Run).Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if r := getRun(t, s, first.Run); r.Status.Phase != spec.RunCancelled {
		t.Fatalf("%+v", r.Status)
	}
	if rec := call(t, s, "POST", "/v1/runs/"+first.Run+"/cancel", tok, nil); rec.Code != http.StatusConflict {
		t.Fatalf("cancel an ended run: %d", rec.Code)
	}

	again := started(t, call(t, s, "POST", "/v1/runs/"+first.Run+"/rerun?failed=1", tok, nil))
	if r := getRun(t, s, again.Run); again.Run == first.Run || r.Spec.Inputs["ref"] != "v1" || !strings.Contains(r.Spec.By, first.Run) {
		t.Fatalf("%+v", r.Spec)
	}

	rec := call(t, s, "GET", "/v1/metrics", tok, nil)
	for _, want := range []string{
		`nothing_run_phase{workflow="deploy",run="` + first.Run + `",phase="cancelled"} 1`,
		`nothing_run_duration_seconds{workflow="deploy",run="` + first.Run + `",phase="cancelled"}`,
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("metrics lack %s", want)
		}
	}
}

// Starts with a key come to the run with it, however many race; a
// priority goes on the run.
func TestWorkflowQueueAPI(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Workflow\nname: q\nspec:\n  concurrency: queue\n  parallel: 4\n  inputs: {item: x}\n  jobs:\n    a: {run: {exec: 'do ${inputs.item}'}}\n"))

	first := started(t, call(t, s, "POST", "/v1/workflows/q/run?key=item-1&priority=7&input.item=1", tok, nil))
	if r := getRun(t, s, first.Run); first.Existing || r.Spec.Key != "item-1" || r.Spec.Priority != 7 || r.Spec.Inputs["item"] != "1" {
		t.Fatalf("%+v %+v", first, r.Spec)
	}
	if again := started(t, call(t, s, "POST", "/v1/workflows/q/run", tok, RunRequest{Key: "item-1"})); again.Run != first.Run || !again.Existing {
		t.Fatalf("%+v", again)
	}
	for _, path := range []string{"/v1/workflows/q/run?priority=high", "/v1/workflows/q/run?key=a%0Ab"} {
		if rec := call(t, s, "POST", path, tok, nil); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", path, rec.Code, rec.Body)
		}
	}

	var wg sync.WaitGroup
	names := make([]string, 8)
	for i := range names {
		wg.Go(func() {
			var out RunStarted
			rec := call(t, s, "POST", "/v1/workflows/q/run", tok, RunRequest{Key: "item-2"})
			json.Unmarshal(rec.Body.Bytes(), &out)
			names[i] = out.Run
		})
	}
	wg.Wait()
	for _, n := range names {
		if n == "" || n != names[0] {
			t.Fatalf("racing starts with one key: %v", names)
		}
	}
	runs, _ := s.Store().List(spec.KindRun, nil)
	if len(runs) != 2 {
		t.Fatalf("%d runs", len(runs))
	}
}

// A run token starts its own workflow and does nothing else.
func TestRunToken(t *testing.T) {
	var got []string
	h := Auth(tok, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = append(got, r.Header.Get("X-Nothing-By")) }))
	run := RunToken(tok, "deploy")
	if run == tok || run == RunToken(tok, "other") || run == ScrapeToken(tok) || run != RunToken(tok, "deploy") {
		t.Fatal("run token isn't a fixed function of the cluster token and the workflow")
	}
	for _, c := range []struct {
		method, path, token string
		code                int
	}{
		{"POST", "/v1/workflows/deploy/run", run, 200},
		{"POST", "/v1/workflows/other/run", run, 401},
		{"GET", "/v1/workflows/deploy/run", run, 401},
		{"POST", "/v1/workflows/deploy/run/x", run, 401},
		{"POST", "/v1/runs/deploy-1/cancel", run, 401},
		{"GET", "/v1/objects/Secret", run, 401},
		{"POST", "/v1/apply", run, 401},
		{"POST", "/v1/workflows/deploy/run", tok, 200},
	} {
		req := httptest.NewRequest(c.method, c.path, nil)
		req.Header.Set("Authorization", "Bearer "+c.token)
		req.Header.Set("X-Nothing-By", "someone else")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != c.code {
			t.Errorf("%s %s: %d, want %d", c.method, c.path, rec.Code, c.code)
		}
	}
	if len(got) != 2 || got[0] != "run token" {
		t.Fatalf("%q", got)
	}
}
