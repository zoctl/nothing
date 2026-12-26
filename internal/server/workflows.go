package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// RunToken is the token that starts runs of one workflow and does nothing
// else, for a git hook or another system to hold.
func RunToken(token, workflow string) string {
	m := hmac.New(sha256.New, []byte(token))
	m.Write([]byte("nothing run " + workflow))
	return hex.EncodeToString(m.Sum(nil))
}

// RunRequest is the body of POST /v1/workflows/{name}/run.
type RunRequest struct {
	Inputs map[string]string `json:"inputs,omitempty"`
	// Key comes to the run with it still going instead of making
	// another (the workflow's dedup).
	Key string `json:"key,omitempty"`
	// Priority puts the run ahead of those with less in a queue.
	Priority int `json:"priority,omitempty"`
}

// RunStarted answers a run's start.
type RunStarted struct {
	Run string `json:"run"`
	// Existing is a run with the key that was there already.
	Existing  bool     `json:"existing,omitempty"`
	Cancelled []string `json:"cancelled,omitempty"` // by concurrency replace
}

func (s *Server) handleRunWorkflow(w http.ResponseWriter, r *http.Request) {
	var req RunRequest
	var b []byte
	if r.Body != nil {
		b, _ = io.ReadAll(io.LimitReader(r.Body, 1<<20))
	}
	if len(strings.TrimSpace(string(b))) > 0 {
		if err := json.Unmarshal(b, &req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
	}
	// ?input.ref=v1, ?key= and ?priority= too, for callers that can't
	// shape a body.
	q := r.URL.Query()
	if k := q.Get("key"); k != "" {
		req.Key = k
	}
	if p := q.Get("priority"); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("priority %q: want a number", p))
			return
		}
		req.Priority = n
	}
	for k, v := range q {
		if name, ok := strings.CutPrefix(k, "input."); ok && len(v) > 0 {
			if req.Inputs == nil {
				req.Inputs = map[string]string{}
			}
			req.Inputs[name] = v[len(v)-1]
		}
	}
	by := r.Header.Get("X-Nothing-By")
	if by == "" {
		by = "api"
	}
	out, code, err := s.startRun(r.Context(), r.PathValue("name"), ctrl.StartRequest{Inputs: req.Inputs, Key: req.Key, Priority: req.Priority, By: by}, nil)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), out)
}

// A checked start has no caller-controlled inputs, dedup key or priority.
// Don't share the unpinned handler's body and query parsing.
func (s *Server) handleCheckedRun(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	path, review := checkedWorkflowStart(name, r.PathValue("uid"), r.PathValue("version"))
	if r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery || r.ContentLength != 0 || len(r.TransferEncoding) != 0 ||
		path == "" || path != r.URL.Path {
		writeErr(w, http.StatusBadRequest, errors.New("expected a checked Workflow start with no body or query"))
		return
	}
	by := "api"
	if g, ok := r.Context().Value(promotionKey{}).(promotionGrant); ok {
		by = "promoter " + g.name
	}
	out, code, err := s.startRun(r.Context(), name, ctrl.StartRequest{By: by}, &review)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), out)
}

// startRun starts a run of a workflow, held to its concurrency, or
// comes to the one going with the same key.
func (s *Server) startRun(ctx context.Context, name string, req ctrl.StartRequest, review *Match) (RunStarted, int, error) {
	var out RunStarted
	code := 0
	err := s.applyFresh(ctx, func() (*store.Batch, error) {
		out, code = RunStarted{}, 0
		o := s.store.Get(spec.KindWorkflow, name)
		if o == nil {
			code = http.StatusNotFound
			return nil, fmt.Errorf("no workflow %q", name)
		}
		// Recheck on every applyFresh retry. Creating a Run also updates the
		// Workflow with IfVersion in the same atomic batch, consuming this review.
		if review != nil && (o.UID != review.UID || o.Version != review.Version) {
			return nil, fmt.Errorf("%w: review the Workflow again", store.ErrConflict)
		}
		push, hook := ctx.Value(pushKey{}).(pushGrant)
		if hook && (o.UID != push.uid || o.Generation != push.generation) {
			return nil, fmt.Errorf("%w: review the Workflow and renew the push grant", store.ErrConflict)
		}
		wf, err := spec.Decode[spec.WorkflowSpec, spec.WorkflowStatus](o)
		if err != nil {
			code = http.StatusInternalServerError
			return nil, err
		}
		var active []*spec.WorkflowRun
		runs, _ := s.store.List(spec.KindRun, func(x *spec.Object) bool { return x.Owner == wf.Ref() })
		for _, ro := range runs {
			if run, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](ro); err == nil {
				active = append(active, run)
			}
		}
		st, err := ctrl.Start(wf, active, req, time.Now(), func(n string) bool { return s.store.Get(spec.KindRun, n) != nil })
		switch {
		case errors.Is(err, ctrl.ErrBusy):
			code = http.StatusConflict
			return nil, err
		case err != nil:
			code = http.StatusBadRequest
			return nil, err
		}
		if review != nil && (!st.New || len(st.Cancel) > 0) {
			return nil, fmt.Errorf("%w: checked starts cannot change another Run", store.ErrConflict)
		}
		// A key collision must never raise priority, cancel another build or
		// acknowledge a different commit or an older Workflow's Run.
		if hook && (len(st.Cancel) != 0 || st.Raised || !st.New && !push.sameBuild(st.Run, wf, req.Inputs["ref"])) {
			return nil, fmt.Errorf("%w: conflicting push build", store.ErrConflict)
		}
		out.Run, out.Existing = st.Run.Name, !st.New
		var ops []store.Op
		switch {
		case st.New:
			ops = append(ops, store.Put(st.Run.Object()).IfVersion(0), store.Put(wf.Object()).IfVersion(wf.Version))
		case st.Raised:
			ops = append(ops, store.Put(st.Run.Object()).IfVersion(st.Run.Version))
		default:
			return nil, nil
		}
		for _, c := range st.Cancel {
			c.Spec.Cancel = true
			ops = append(ops, store.Put(c.Object()).IfVersion(c.Version))
			out.Cancelled = append(out.Cancelled, c.Name)
		}
		b := &store.Batch{Ops: ops, Atomic: true}
		if g, ok := ctx.Value(promotionKey{}).(promotionGrant); ok {
			g.bind(b)
		}
		return b, nil
	})
	if err != nil && code == 0 {
		code = errCode(err)
	}
	return out, code, err
}

// handleCancelJob stops a Job's tries and keeps it, logs and all.
func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	code := 0
	err := s.applyFresh(r.Context(), func() (*store.Batch, error) {
		o := s.store.Get(spec.KindJob, name)
		if o == nil {
			code = http.StatusNotFound
			return nil, fmt.Errorf("no job %q", name)
		}
		j, err := spec.Decode[spec.JobSpec, spec.JobStatus](o)
		if err != nil {
			return nil, err
		}
		if j.Status.Done() {
			code = http.StatusConflict
			return nil, fmt.Errorf("%s has ended, %s", name, j.Status.Phase)
		}
		if j.Spec.Cancel {
			return nil, nil
		}
		j.Spec.Cancel = true
		return &store.Batch{Ops: []store.Op{store.Put(j.Object()).IfVersion(j.Version)}}, nil
	})
	if err != nil {
		if code == 0 {
			code = errCode(err)
		}
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), map[string]string{"job": name})
}

// handleRunAction changes a run as people may: cancel it, approve one of
// its jobs (?job=), or start it again (rerun, ?failed=1 for only the jobs
// that didn't succeed).
func (s *Server) handleRunAction(w http.ResponseWriter, r *http.Request) {
	name, action := r.PathValue("name"), r.PathValue("action")
	if action == "rerun" {
		s.rerun(w, r, name)
		return
	}
	if action != "cancel" && action != "approve" {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no action %q: cancel, approve or rerun", action))
		return
	}
	job := r.URL.Query().Get("job")
	code := 0
	err := s.applyFresh(r.Context(), func() (*store.Batch, error) {
		o := s.store.Get(spec.KindRun, name)
		if o == nil {
			code = http.StatusNotFound
			return nil, fmt.Errorf("no run %q", name)
		}
		run, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
		if err != nil {
			return nil, err
		}
		if run.Status.Done() {
			code = http.StatusConflict
			return nil, fmt.Errorf("%s has ended, %s", name, run.Status.Phase)
		}
		switch action {
		case "cancel":
			if run.Spec.Cancel {
				return nil, nil
			}
			run.Spec.Cancel = true
		case "approve":
			wj, ok := run.Spec.Jobs[job]
			if !ok || wj.Wait != spec.WaitApproval {
				code = http.StatusBadRequest
				return nil, fmt.Errorf("%s has no job %q that waits for an approval", name, job)
			}
			if slices.Contains(run.Spec.Approved, job) {
				return nil, nil
			}
			run.Spec.Approved = append(run.Spec.Approved, job)
		}
		return &store.Batch{Ops: []store.Op{store.Put(run.Object()).IfVersion(run.Version)}}, nil
	})
	if err != nil {
		if code == 0 {
			code = errCode(err)
		}
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), map[string]string{"run": name})
}

// rerun makes the workflow's next run from a run's copy of the jobs and
// its inputs. With failed, the jobs that succeeded come over as they
// ended, outputs and all, and only the rest run.
func (s *Server) rerun(w http.ResponseWriter, r *http.Request, name string) {
	failed := r.URL.Query().Get("failed") != ""
	var out RunStarted
	code := 0
	err := s.applyFresh(r.Context(), func() (*store.Batch, error) {
		out, code = RunStarted{}, 0
		o := s.store.Get(spec.KindRun, name)
		if o == nil {
			code = http.StatusNotFound
			return nil, fmt.Errorf("no run %q", name)
		}
		old, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
		if err != nil {
			return nil, err
		}
		if failed && !old.Status.Done() {
			code = http.StatusConflict
			return nil, fmt.Errorf("%s is still going: -failed takes over what a run ended with", name)
		}
		wo := s.store.Get(spec.KindWorkflow, old.Spec.Workflow)
		if wo == nil {
			code = http.StatusNotFound
			return nil, fmt.Errorf("no workflow %q", old.Spec.Workflow)
		}
		wf, err := spec.Decode[spec.WorkflowSpec, spec.WorkflowStatus](wo)
		if err != nil {
			return nil, err
		}
		var active []*spec.WorkflowRun
		runs, _ := s.store.List(spec.KindRun, func(x *spec.Object) bool { return x.Owner == wf.Ref() })
		for _, ro := range runs {
			if run, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](ro); err == nil {
				active = append(active, run)
			}
		}
		cancel, err := ctrl.Admit(wf, active)
		if err != nil {
			code = http.StatusConflict
			return nil, err
		}
		run, err := ctrl.Rerun(wf, old, failed, "rerun of "+name, time.Now(), func(n string) bool { return s.store.Get(spec.KindRun, n) != nil })
		if err != nil {
			return nil, err
		}
		ops := []store.Op{store.Put(run.Object()).IfVersion(0), store.Put(wf.Object()).IfVersion(wf.Version)}
		for _, c := range cancel {
			c.Spec.Cancel = true
			ops = append(ops, store.Put(c.Object()).IfVersion(c.Version))
			out.Cancelled = append(out.Cancelled, c.Name)
		}
		out.Run = run.Name
		return &store.Batch{Ops: ops, Atomic: true}, nil
	})
	if err != nil {
		if code == 0 {
			code = errCode(err)
		}
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), out)
}

// runTokenPath is the workflow a run token may start, for the one
// request it may make.
func runTokenPath(r *http.Request) (string, bool) {
	if r.Method != http.MethodPost {
		return "", false
	}
	rest, ok := strings.CutPrefix(r.URL.Path, "/v1/workflows/")
	if !ok {
		return "", false
	}
	name, ok := strings.CutSuffix(rest, "/run")
	if !ok || name == "" || strings.Contains(name, "/") {
		return "", false
	}
	return name, true
}
