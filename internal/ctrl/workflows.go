package ctrl

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// ErrBusy is a run refused by its workflow's concurrency, forbid.
var ErrBusy = errors.New("busy")

// NewRun is the next run of w, with inputs over w's defaults, started by
// by for the time t. It counts the run in w's status, which the caller
// writes with it; taken says whether a name is in use already.
func NewRun(w *spec.Workflow, inputs map[string]string, by string, t time.Time, taken func(string) bool) (*spec.WorkflowRun, error) {
	in := spec.StringMap{}
	for k, val := range w.Spec.Inputs {
		in[k] = val
	}
	for _, k := range sorted(inputs) {
		if _, ok := w.Spec.Inputs[k]; !ok {
			return nil, fmt.Errorf("workflow %s has no input %q", w.Name, k)
		}
		in[k] = inputs[k]
	}
	if len(in) == 0 {
		in = nil
	}
	var jobs map[string]spec.WorkflowJob
	b, _ := json.Marshal(w.Spec.Jobs)
	json.Unmarshal(b, &jobs)
	labels := map[string]string{"workflow": w.Name}
	for k, val := range w.Labels {
		labels[k] = val
	}
	for {
		w.Status.Runs++
		if name := spec.RunName(w.Name, w.Status.Runs); taken == nil || !taken(name) {
			break
		}
	}
	return &spec.WorkflowRun{
		Meta: spec.Meta{Kind: spec.KindRun, Name: spec.RunName(w.Name, w.Status.Runs), Labels: labels, Owner: w.Ref()},
		Spec: spec.WorkflowRunSpec{Workflow: w.Name, Generation: w.Generation, Number: w.Status.Runs, Inputs: in, By: by,
			For: t.UTC(), Deadline: w.Spec.Deadline, Workspace: w.Spec.Workspace,
			DedicatedWorker: w.Spec.DedicatedWorker, Jobs: jobs},
		Status: spec.WorkflowRunStatus{Phase: spec.RunPending},
	}, nil
}

// Rerun is w's next run from old's copy of the jobs and its inputs. With
// failed, old's jobs that succeeded come over as they ended, outputs and
// all, and only the rest run.
func Rerun(w *spec.Workflow, old *spec.WorkflowRun, failed bool, by string, t time.Time, taken func(string) bool) (*spec.WorkflowRun, error) {
	r, err := NewRun(w, nil, by, t, taken)
	if err != nil {
		return nil, err
	}
	b, _ := json.Marshal(old.Spec.Jobs)
	r.Spec.Jobs = nil
	json.Unmarshal(b, &r.Spec.Jobs)
	r.Spec.Inputs, r.Spec.Priority = copyMap(old.Spec.Inputs), old.Spec.Priority
	r.Spec.Generation, r.Spec.Deadline = old.Spec.Generation, old.Spec.Deadline
	r.Spec.Workspace, r.Spec.DedicatedWorker = old.Spec.Workspace, old.Spec.DedicatedWorker
	if failed && !r.Spec.Workspace { // a workspace's files are on the run's node, gone with it
		for _, jn := range sorted(old.Status.Jobs) {
			if js := old.Status.Jobs[jn]; js.Phase == spec.JobSucceeded {
				if r.Status.Jobs == nil {
					r.Status.Jobs = map[string]*spec.RunJobStatus{}
				}
				r.Status.Jobs[jn] = &spec.RunJobStatus{Phase: spec.JobSucceeded, Tries: js.Tries, Node: js.Node,
					Started: js.Started, Finished: js.Finished, Outputs: copyMap(js.Outputs), Message: "from " + old.Name}
			}
		}
	}
	return r, nil
}

// Admit holds a new run of w to w's concurrency, given the runs of w not
// done yet: it returns the ones to cancel (replace), or ErrBusy (forbid).
func Admit(w *spec.Workflow, active []*spec.WorkflowRun) ([]*spec.WorkflowRun, error) {
	var going []*spec.WorkflowRun
	for _, r := range active {
		if !r.Status.Done() && !r.Spec.Cancel {
			going = append(going, r)
		}
	}
	if len(going) == 0 {
		return nil, nil
	}
	switch w.Spec.Concurrency {
	case "replace":
		return going, nil
	case "allow", "queue":
		return nil, nil
	}
	return nil, fmt.Errorf("%w: %s is still going", ErrBusy, going[0].Name)
}

// StartRequest is what a start of a run asks for.
type StartRequest struct {
	Inputs   map[string]string
	Key      string
	Priority int
	By       string
	Labels   map[string]string
}

// Started is what a start does: Run is the new run, or with New false
// the one going with the same key, which Raised says took the start's
// higher priority. Cancel are the runs concurrency replace cancels.
type Started struct {
	Run    *spec.WorkflowRun
	New    bool
	Raised bool
	Cancel []*spec.WorkflowRun
}

// Start is a start of a run of w, given w's runs: a run with the same
// key that the workflow's dedup takes in, or a new run held to its
// concurrency. The caller writes it all in one batch with w, whose run
// count it moved on, so two starts can't both make a run.
func Start(w *spec.Workflow, runs []*spec.WorkflowRun, req StartRequest, t time.Time, taken func(string) bool) (*Started, error) {
	if err := spec.ValidRunKey(req.Key); err != nil {
		return nil, err
	}
	if same := Same(w, runs, req.Key); same != nil {
		out := &Started{Run: same}
		if req.Priority > same.Spec.Priority && same.Status.Phase == spec.RunPending {
			same.Spec.Priority, out.Raised = req.Priority, true
		}
		return out, nil
	}
	cancel, err := Admit(w, runs)
	if err != nil {
		return nil, err
	}
	r, err := NewRun(w, req.Inputs, req.By, t, taken)
	if err != nil {
		return nil, err
	}
	r.Spec.Key, r.Spec.Priority = req.Key, req.Priority
	for k, val := range req.Labels {
		r.Labels[k] = val
	}
	return &Started{Run: r, New: true, Cancel: cancel}, nil
}

// Same is the run of w with key that a start with it comes to, or nil:
// one not ended or cancelled, or with dedup pending one not started.
func Same(w *spec.Workflow, runs []*spec.WorkflowRun, key string) *spec.WorkflowRun {
	if key == "" {
		return nil
	}
	for _, r := range runs {
		if r.Spec.Key != key || r.Spec.Cancel || r.Status.Done() {
			continue
		}
		if w.Spec.Dedup == spec.DedupPending && r.Status.Phase != spec.RunPending {
			continue
		}
		return r
	}
	return nil
}

// runsOf is every run of each workflow, by number.
func (v *View) runsOf() map[string][]*spec.WorkflowRun {
	by := map[string][]*spec.WorkflowRun{}
	for _, name := range sorted(v.Runs) {
		r := v.Runs[name]
		by[r.Owner] = append(by[r.Owner], r)
	}
	for _, rs := range by {
		sort.Slice(rs, func(a, b int) bool { return rs[a].Spec.Number < rs[b].Spec.Number })
	}
	return by
}

// workflows starts the runs that may start, keeps each workflow's last
// run in its status and deletes finished runs past keep.
func workflows(v *View) {
	if len(v.Workflows) == 0 {
		return
	}
	by := v.runsOf()
	for _, name := range sorted(v.Workflows) {
		w := v.Workflows[name]
		st := w.Status
		running := 0
		var finished, pending []*spec.WorkflowRun
		for _, r := range by[w.Ref()] {
			switch {
			case r.Status.Done():
				finished = append(finished, r)
			case r.Status.Phase == spec.RunRunning:
				running++
			case r.Status.Phase == spec.RunPending && !r.Spec.Cancel:
				pending = append(pending, r)
			}
		}
		// The highest priority first, then the oldest.
		sort.SliceStable(pending, func(a, b int) bool { return pending[a].Spec.Priority > pending[b].Spec.Priority })
		limit := 0 // none
		if w.Spec.Concurrency == "queue" {
			limit = max(1, w.Spec.Parallel)
		}
		started := 0
		for _, r := range pending {
			if limit > 0 && running >= limit {
				break
			}
			r.Status.Phase, r.Status.Started = spec.RunRunning, v.Now
			save(v, r)
			running++
			started++
		}
		st.Pending, st.Running = len(pending)-started, running
		sort.Slice(finished, func(a, b int) bool { return finished[a].Spec.Number > finished[b].Spec.Number })
		if len(finished) > 0 {
			last := finished[0]
			st.Last, st.LastPhase = last.Name, last.Status.Phase
		}
		for _, r := range finished {
			if r.Status.Phase == spec.RunSucceeded && r.Status.Finished.After(st.LastSuccess) {
				st.LastSuccess = r.Status.Finished
			}
		}
		for i, r := range finished {
			if i >= w.Spec.KeepCount() || (w.Spec.KeepFor > 0 && !v.Now.Before(r.Status.Finished.Add(w.Spec.KeepFor.D()))) {
				remove(v, r, v.Runs)
			}
		}
		if st != w.Status {
			w.Status = st
			save(v, w)
		}
	}
}

// runs moves each run along: it makes a Job for each job whose needs
// have ended, mirrors those Jobs' phases, and ends the run when every job
// has ended, it's cancelled, or it's past its deadline. Finished runs
// cost nothing.
func runs(v *View) {
	for _, name := range sorted(v.Runs) {
		r := v.Runs[name]
		if r.Status.Done() || (r.Status.Phase != spec.RunRunning && !r.Spec.Cancel) {
			continue
		}
		// A Schedule can create a Run earlier in this tick. Its workspace
		// Jobs need the UID assigned when that creation commits.
		if r.Spec.Workspace && r.UID == 0 {
			continue
		}
		st := cloneRunStatus(&r.Status)
		v.stepRun(r, st)
		if !sameStatus(st, &r.Status) {
			r.Status = *st
			save(v, r)
		}
	}
}

func cloneRunStatus(s *spec.WorkflowRunStatus) *spec.WorkflowRunStatus {
	c := *s
	c.Jobs = make(map[string]*spec.RunJobStatus, len(s.Jobs))
	for k, js := range s.Jobs {
		j := *js
		j.Jobs = slices.Clone(js.Jobs)
		j.Outputs = copyMap(js.Outputs)
		c.Jobs[k] = &j
	}
	return &c
}

func copyMap(m spec.StringMap) spec.StringMap {
	if m == nil {
		return nil
	}
	c := make(spec.StringMap, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func sameStatus(a, b *spec.WorkflowRunStatus) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

func (v *View) stepRun(r *spec.WorkflowRun, st *spec.WorkflowRunStatus) {
	order, err := spec.JobOrder(r.Spec.Jobs)
	if err != nil {
		v.endRun(r, st, spec.RunFailed, err.Error())
		return
	}
	for _, jn := range order {
		if st.Jobs[jn] == nil {
			st.Jobs[jn] = &spec.RunJobStatus{Phase: spec.JobPending}
		}
	}
	if st.Started.IsZero() {
		st.Started = v.Now
	}
	switch {
	case r.Spec.Cancel:
		v.endRun(r, st, spec.RunCancelled, "cancelled")
		return
	case r.Spec.Deadline > 0 && !v.Now.Before(st.Started.Add(r.Spec.Deadline.D())):
		v.endRun(r, st, spec.RunCancelled, "past its deadline of "+r.Spec.Deadline.D().String())
		return
	}
	if r.Spec.Workspace && st.Node != "" {
		if n := v.Nodes[st.Node]; n == nil || !n.Status.Ready {
			v.endRun(r, st, spec.RunFailed, "its workspace's node "+st.Node+" is down")
			return
		}
	}
	for _, jn := range order {
		v.stepJob(r, st, jn)
	}
	failed := ""
	for _, jn := range order {
		js := st.Jobs[jn]
		if !js.Final() {
			st.Message = ""
			return
		}
		if failed == "" && (js.Phase == spec.JobFailed || js.Phase == spec.JobCancelled) {
			failed = jn
		}
	}
	st.Finished = v.Now
	if failed != "" {
		st.Phase, st.Message = spec.RunFailed, "job "+failed+" "+st.Jobs[failed].Phase
		if m := st.Jobs[failed].Message; m != "" {
			st.Message += ": " + m
		}
	} else {
		st.Phase, st.Message = spec.RunSucceeded, ""
	}
}

// endRun cancels what's still going and ends the run.
func (v *View) endRun(r *spec.WorkflowRun, st *spec.WorkflowRunStatus, phase, msg string) {
	for _, jn := range sorted(st.Jobs) {
		js := st.Jobs[jn]
		if js.Final() {
			continue
		}
		for _, n := range js.Jobs {
			if j := v.Jobs[n]; j != nil && !j.Status.Done() && !j.Spec.Cancel {
				j.Spec.Cancel = true
				save(v, j)
			}
		}
		js.Phase, js.Message = spec.JobCancelled, msg
		if !js.Started.IsZero() {
			js.Finished = v.Now
		}
	}
	if st.Started.IsZero() {
		st.Started = v.Now
	}
	st.Phase, st.Message, st.Finished = phase, msg, v.Now
}

// stepJob moves one job of a run along.
func (v *View) stepJob(r *spec.WorkflowRun, st *spec.WorkflowRunStatus, jn string) {
	js := st.Jobs[jn]
	if js.Final() {
		return
	}
	wj := r.Spec.Jobs[jn]
	if js.Phase == spec.JobPending && len(js.Jobs) == 0 && !v.adopt(r, jn, js, len(wj.Combos())) {
		for _, n := range wj.Needs {
			if !st.Jobs[n].Final() {
				return
			}
		}
		if why := whenFails(&wj, r.Spec.Jobs, st); why != "" {
			js.Phase, js.Message = spec.JobSkipped, why
			return
		}
		if wj.If != "" {
			sel, _ := spec.ParseSelector(wj.If)
			if !sel.Matches(runValues(r, st)) {
				js.Phase, js.Message = spec.JobSkipped, "if "+wj.If+" doesn't hold"
				return
			}
		}
		if wj.Wait != "" {
			js.Phase, js.Started = spec.JobWaiting, v.Now
		}
	}
	if js.Phase == spec.JobWaiting {
		done := false
		if wj.Wait == spec.WaitApproval {
			done = slices.Contains(r.Spec.Approved, jn)
			js.Message = "waits for an approval"
		} else if d, err := time.ParseDuration(wj.Wait); err == nil {
			done = !v.Now.Before(js.Started.Add(d))
			js.Message = "waits until " + js.Started.Add(d).Format(time.RFC3339)
		}
		if done {
			js.Phase, js.Finished, js.Message = spec.JobSucceeded, v.Now, ""
		}
		return
	}
	combos := wj.Combos()
	if r.Spec.Workspace && st.Node == "" && len(js.Jobs) == 0 {
		for _, other := range sorted(st.Jobs) {
			if other != jn && len(st.Jobs[other].Jobs) > 0 {
				js.Message = "waits for the workspace's node"
				return // the first job picks the node the rest go on
			}
		}
	}
	v.adopt(r, jn, js, len(combos))
	succeeded, failed, cancelled, active, tries := 0, 0, 0, 0, 0
	var why, waiting string
	started := false
	var lastAt time.Time
	for _, n := range js.Jobs {
		j := v.Jobs[n]
		if j == nil {
			failed++
			why = n + " was deleted"
			continue
		}
		tries += j.Status.Attempts
		switch j.Status.Phase {
		case spec.JobSucceeded:
			succeeded++
		case spec.JobFailed:
			failed++
			why = j.Status.Message
		case spec.JobCancelled:
			cancelled++
		default:
			active++
			if j.Status.Phase == spec.JobPending && waiting == "" {
				waiting = j.Status.Message
			}
		}
		started = started || j.Status.Phase != spec.JobPending
		for _, in := range v.owned(j.Ref()) {
			if !in.Created.Before(lastAt) {
				lastAt, js.Node = in.Created, in.Spec.Node
			}
		}
	}
	if r.Spec.Workspace && st.Node == "" && js.Node != "" {
		st.Node = js.Node
	}
	limit := len(combos)
	if wj.Parallel > 0 {
		limit = wj.Parallel
	}
	for len(js.Jobs) < len(combos) && active < limit && failed+cancelled == 0 {
		if r.Spec.Workspace && st.Node == "" && len(js.Jobs) > 0 {
			break
		}
		i := len(js.Jobs)
		j := v.runJob(r, st, jn, &wj, combos[i], i)
		js.Jobs = append(js.Jobs, j.Name)
		active++
	}
	js.Tries = tries
	if len(js.Jobs) > 0 && js.Started.IsZero() {
		js.Started = v.Now
	}
	switch {
	case active > 0 || (failed+cancelled == 0 && len(js.Jobs) < len(combos)):
		js.Phase, js.Message = spec.JobPending, waiting
		if started {
			js.Phase = spec.JobRunning
		}
	case failed > 0:
		js.Phase, js.Finished, js.Message = spec.JobFailed, v.Now, why
	case cancelled > 0:
		js.Phase, js.Finished, js.Message = spec.JobCancelled, v.Now, ""
	default:
		js.Phase, js.Finished, js.Message = spec.JobSucceeded, v.Now, ""
		if len(js.Jobs) == 1 && !wj.Every {
			js.Outputs = v.outputs(v.Jobs[js.Jobs[0]])
		}
	}
}

// adopt takes in the Jobs of a run's job made by a pass whose write of
// the run was lost, and says whether there were any.
func (v *View) adopt(r *spec.WorkflowRun, jn string, js *spec.RunJobStatus, n int) bool {
	for i := len(js.Jobs); i < n; i++ {
		name := spec.RunJobName(r.Name, jn, i)
		if j := v.Jobs[name]; j == nil || j.Owner != r.Ref() {
			break
		}
		js.Jobs = append(js.Jobs, name)
	}
	return len(js.Jobs) > 0
}

// outputs are those of j's try that succeeded.
func (v *View) outputs(j *spec.Job) spec.StringMap {
	for _, in := range v.owned(j.Ref()) {
		if in.Spec.Generation == j.Generation && in.Status.Phase == spec.PhaseSucceeded {
			return copyMap(in.Status.Outputs)
		}
	}
	return nil
}

// runJob makes the Job for matrix entry i of a run's job.
func (v *View) runJob(r *spec.WorkflowRun, st *spec.WorkflowRunStatus, jn string, wj *spec.WorkflowJob, combo map[string]string, i int) *spec.Job {
	known := func(ref string) (string, bool) {
		head, rest, _ := strings.Cut(ref, ".")
		switch head {
		case "matrix":
			val, ok := combo[rest]
			return val, ok
		case "jobs":
			other, key, ok := strings.Cut(rest, ".outputs.")
			if !ok {
				return "", false
			}
			if js := st.Jobs[other]; js != nil {
				return js.Outputs[key], true
			}
			return "", true
		}
		val, ok := runValues(r, st)[ref]
		return val, ok
	}
	js := wj.JobSpec.Fill(known)
	// With a matrix the workflow itself limits combinations, not nodes.
	if len(wj.Matrix) == 0 {
		js.Parallel = wj.Parallel
	}
	js.Priority += r.Spec.Priority
	js.DedicatedWorker = r.Spec.DedicatedWorker
	if r.Spec.Workspace {
		js.Workspace, js.WorkspaceUID = r.Name, r.UID
		if st.Node != "" {
			if js.Placement.Nodes == nil {
				js.Placement.Nodes = spec.Selector{}
			}
			js.Placement.Nodes["name"] = st.Node
		}
	}
	env := spec.StringMap{"NOTHING_WORKFLOW": r.Spec.Workflow, "NOTHING_WORKFLOW_RUN": r.Name, "NOTHING_WORKFLOW_JOB": jn}
	for k, val := range js.Env {
		env[k] = val
	}
	js.Env = env
	labels := map[string]string{}
	for k, val := range r.Labels {
		labels[k] = val
	}
	labels["run"] = r.Name
	j := &spec.Job{
		Meta:   spec.Meta{Kind: spec.KindJob, Name: spec.RunJobName(r.Name, jn, i), Labels: labels, Owner: r.Ref()},
		Spec:   js,
		Status: spec.JobStatus{Phase: spec.JobPending},
	}
	v.Jobs[j.Name] = j
	save(v, j)
	return j
}

// runValues are what an if and ${...} may name of a run: its inputs,
// name, number and time, its workflow's name, and the outputs of the
// jobs that have them.
func runValues(r *spec.WorkflowRun, st *spec.WorkflowRunStatus) map[string]string {
	m := map[string]string{
		"run.name": r.Name, "run.number": strconv.Itoa(r.Spec.Number),
		"run.time": r.Spec.For.Format(time.RFC3339), "workflow.name": r.Spec.Workflow,
	}
	for k, val := range r.Spec.Inputs {
		m["inputs."+k] = val
	}
	for jn, js := range st.Jobs {
		for k, val := range js.Outputs {
			m["jobs."+jn+".outputs."+k] = val
		}
	}
	return m
}

// whenFails says why a job whose needs have all ended doesn't run, or "".
func whenFails(wj *spec.WorkflowJob, jobs map[string]spec.WorkflowJob, st *spec.WorkflowRunStatus) string {
	switch wj.When {
	case spec.WhenAlways:
		return ""
	case spec.WhenFailure:
		for _, n := range wj.Needs {
			if broke(n, jobs, st, map[string]bool{}) {
				return ""
			}
		}
		return "nothing it needs failed"
	}
	for _, n := range wj.Needs {
		if st.Jobs[n].Phase != spec.JobSucceeded {
			return n + " " + st.Jobs[n].Phase
		}
	}
	return ""
}

// broke is a job that failed or was cancelled, or was skipped because
// one it needed did.
func broke(jn string, jobs map[string]spec.WorkflowJob, st *spec.WorkflowRunStatus, seen map[string]bool) bool {
	if seen[jn] {
		return false
	}
	seen[jn] = true
	js := st.Jobs[jn]
	switch js.Phase {
	case spec.JobFailed, spec.JobCancelled:
		return true
	case spec.JobSkipped:
		for _, n := range jobs[jn].Needs {
			if broke(n, jobs, st, seen) {
				return true
			}
		}
	}
	return false
}
