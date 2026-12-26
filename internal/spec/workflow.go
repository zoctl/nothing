package spec

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Workflow is jobs with an order between them. Starting one makes a Run,
// which makes a Job for each of its jobs once the ones it needs are done.
type WorkflowSpec struct {
	// Inputs are what a run may set, with their defaults.
	Inputs StringMap `json:"inputs,omitempty"`
	// Concurrency is what a run does while another is going: forbid
	// refuses it, replace cancels the other, allow runs both and queue
	// waits for the other to end.
	Concurrency string `json:"concurrency,omitempty"`
	// Parallel is how many runs go at once with queue (1). The rest
	// wait, the highest priority first, then the oldest.
	Parallel int `json:"parallel,omitempty"`
	// Dedup is which runs a start with a key comes to instead of making
	// another: active ones, pending or running (the default), or only
	// pending ones.
	Dedup string `json:"dedup,omitempty"`
	Keep  *int   `json:"keep,omitempty"` // finished runs kept (10)
	// KeepFor removes a finished run this long after it ended, even
	// when keep would keep it.
	KeepFor  Duration `json:"keepFor,omitempty"`
	Deadline Duration `json:"deadline,omitempty"` // for the whole run
	// Workspace puts every job of a run on the node its first one ran
	// on, with a directory they share (${workspace}).
	Workspace bool `json:"workspace,omitempty"`
	// DedicatedWorker waits for a worker reserved for this run instead
	// of letting the first job choose a shared node.
	DedicatedWorker bool                   `json:"dedicatedWorker,omitempty"`
	Jobs            map[string]WorkflowJob `json:"jobs"`
}

// WorkflowJob is a Job's spec plus its place in the workflow.
type WorkflowJob struct {
	JobSpec
	Needs []string `json:"needs,omitempty"`
	// When is what the needs have to have done: success (the default),
	// failure (one failed or was cancelled) or always.
	When string `json:"when,omitempty"`
	// If is a selector over the values ${...} takes, like
	// "inputs.env=prod": the job is skipped when it doesn't match.
	If string `json:"if,omitempty"`
	// Matrix runs the job once for each combination of these values,
	// Parallel of them at once (all when 0).
	Matrix   map[string]StringList `json:"matrix,omitempty"`
	Parallel int                   `json:"parallel,omitempty"`
	// Wait makes the job one that runs nothing: approval waits for
	// somebody to approve it, a duration like 10m for that long.
	Wait string `json:"wait,omitempty"`
}

// WaitApproval is the Wait of a job that waits for an approval.
const WaitApproval = "approval"

// When values.
const (
	WhenSuccess = "success"
	WhenFailure = "failure"
	WhenAlways  = "always"
)

// StringList is a list of strings that also takes YAML's numbers and
// bools as their text.
type StringList []string

func (l *StringList) UnmarshalJSON(b []byte) error {
	var raw []any
	if err := json.Unmarshal(b, &raw); err != nil {
		return errors.New("want a list")
	}
	out := make(StringList, len(raw))
	for i, v := range raw {
		switch v := v.(type) {
		case string:
			out[i] = v
		case float64, bool:
			out[i] = fmt.Sprint(v)
		default:
			return fmt.Errorf("item %d: want a string", i)
		}
	}
	*l = out
	return nil
}

func (s *WorkflowSpec) KeepCount() int {
	if s.Keep == nil {
		return 10
	}
	return *s.Keep
}

type WorkflowStatus struct {
	Runs        int       `json:"runs,omitempty"` // the number of the last run made
	Last        string    `json:"last,omitempty"` // the last run to end
	LastPhase   string    `json:"lastPhase,omitempty"`
	LastSuccess time.Time `json:"lastSuccess,omitzero"`
	Pending     int       `json:"pending,omitempty"` // runs waiting to start
	Running     int       `json:"running,omitempty"`
	Message     string    `json:"message,omitempty"`
}

// Dedup values.
const (
	DedupActive  = "active"
	DedupPending = "pending"
)

// MaxRunKey is the longest key a run may have.
const MaxRunKey = 256

// ValidRunKey says what's wrong with a run's key, if anything.
func ValidRunKey(k string) error {
	if len(k) > MaxRunKey {
		return fmt.Errorf("key: %d bytes, more than %d", len(k), MaxRunKey)
	}
	if !utf8.ValidString(k) {
		return errors.New("key: not UTF-8")
	}
	for _, r := range k {
		if unicode.IsControl(r) {
			return errors.New("key: no control characters")
		}
	}
	return nil
}

// WorkflowRunSpec is one run of a workflow, written by the cluster: a
// copy of the workflow's jobs as they were, so a later apply doesn't
// change a run in flight. People set Cancel and Approved.
type WorkflowRunSpec struct {
	Workflow   string    `json:"workflow"`
	Generation uint64    `json:"generation,omitempty"` // of the workflow
	Number     int       `json:"number"`
	Inputs     StringMap `json:"inputs,omitempty"`
	By         string    `json:"by,omitempty"`
	For        time.Time `json:"for,omitzero"` // the time it's for
	// Key is what starts with the same key come to while this run is
	// still going (the workflow's dedup).
	Key string `json:"key,omitempty"`
	// Priority puts the run ahead of those with less in a queue, and
	// is added to each of its Jobs'.
	Priority        int                    `json:"priority,omitempty"`
	Deadline        Duration               `json:"deadline,omitempty"`
	Workspace       bool                   `json:"workspace,omitempty"`
	DedicatedWorker bool                   `json:"dedicatedWorker,omitempty"`
	Jobs            map[string]WorkflowJob `json:"jobs"`
	// Worker is claimed once, before a dedicated worker can connect.
	Worker   string   `json:"worker,omitempty"`
	Cancel   bool     `json:"cancel,omitempty"`
	Approved []string `json:"approved,omitempty"`
}

const (
	RunPending   = "pending"
	RunRunning   = "running"
	RunSucceeded = "succeeded"
	RunFailed    = "failed"
	RunCancelled = "cancelled"

	// A job of a run is also one of these.
	JobSkipped = "skipped"
	JobWaiting = "waiting"
)

type WorkflowRunStatus struct {
	Phase    string                   `json:"phase,omitempty"`
	Started  time.Time                `json:"started,omitzero"`
	Finished time.Time                `json:"finished,omitzero"`
	Node     string                   `json:"node,omitempty"` // a workspace's
	Message  string                   `json:"message,omitempty"`
	Jobs     map[string]*RunJobStatus `json:"jobs,omitempty"`
}

// WorkspaceActive pins assignments and access to the claimed worker or,
// for ordinary workspaces, the node picked by the first placement.
func WorkspaceActive(r *WorkflowRun, node string) bool {
	if r.Spec.DedicatedWorker && (r.Spec.Worker == "" || r.Spec.Worker != node) {
		return false
	}
	return r.Spec.Workspace && !r.Spec.Cancel && r.Status.Phase == RunRunning && (r.Status.Node == "" || r.Status.Node == node)
}

func (s *WorkflowRunStatus) Done() bool {
	return s.Phase == RunSucceeded || s.Phase == RunFailed || s.Phase == RunCancelled
}

// RunJobStatus is one job of a run: pending until its needs end, then
// what its Jobs did, or skipped.
type RunJobStatus struct {
	Phase    string    `json:"phase"`
	Jobs     []string  `json:"jobs,omitempty"` // the Job objects made, one per matrix entry
	Tries    int       `json:"tries,omitempty"`
	Node     string    `json:"node,omitempty"` // of the last try
	Started  time.Time `json:"started,omitzero"`
	Finished time.Time `json:"finished,omitzero"`
	Outputs  StringMap `json:"outputs,omitempty"`
	Message  string    `json:"message,omitempty"`
}

// Final is a job that won't change again.
func (s *RunJobStatus) Final() bool {
	switch s.Phase {
	case JobSucceeded, JobFailed, JobCancelled, JobSkipped:
		return true
	}
	return false
}

const (
	maxWorkflowSpec = 256 << 10
	maxWorkflowJobs = 100
	maxMatrix       = 64
	// MaxWorkflowName and MaxWorkflowJobName leave room for what runs
	// add: release-42-build-0 and an instance's -abcde stay under 63.
	MaxWorkflowName    = 24
	MaxWorkflowJobName = 20
)

var inputRE = regexp.MustCompile(`^[A-Za-z_][-A-Za-z0-9_]*$`)

func validInputs(m StringMap) error {
	for k := range m {
		if !inputRE.MatchString(k) {
			return fmt.Errorf("input %q: letters, digits, _ and -", k)
		}
	}
	return nil
}

func (s *WorkflowSpec) validate() error {
	if err := validInputs(s.Inputs); err != nil {
		return err
	}
	switch s.Concurrency {
	case "":
		s.Concurrency = "forbid"
	case "forbid", "allow", "replace", "queue":
	default:
		return fmt.Errorf("concurrency %q: want forbid, allow, replace or queue", s.Concurrency)
	}
	switch {
	case s.Parallel < 0:
		return errors.New("parallel can't be negative")
	case s.Parallel > 0 && s.Concurrency != "queue":
		return errors.New("parallel only with concurrency queue")
	}
	switch s.Dedup {
	case "", DedupActive, DedupPending:
	default:
		return fmt.Errorf("dedup %q: want active or pending", s.Dedup)
	}
	if s.KeepCount() < 0 {
		return errors.New("keep can't be negative")
	}
	if s.KeepFor < 0 {
		return errors.New("keepFor can't be negative")
	}
	if s.Deadline < 0 {
		return errors.New("deadline can't be negative")
	}
	if s.DedicatedWorker && !s.Workspace {
		return errors.New("dedicatedWorker requires workspace: true")
	}
	if len(s.Jobs) == 0 {
		return errors.New("jobs: at least one")
	}
	if len(s.Jobs) > maxWorkflowJobs {
		return fmt.Errorf("jobs: %d, more than %d", len(s.Jobs), maxWorkflowJobs)
	}
	for _, name := range sortedKeys(s.Jobs) {
		j := s.Jobs[name]
		if err := ValidName(name, MaxWorkflowJobName); err != nil {
			return fmt.Errorf("job: %w", err)
		}
		if s.DedicatedWorker && j.Every {
			return fmt.Errorf("job %s: every conflicts with dedicatedWorker", name)
		}
		if err := j.validate(s.Jobs); err != nil {
			return fmt.Errorf("job %s: %w", name, err)
		}
		s.Jobs[name] = j
	}
	if _, err := JobOrder(s.Jobs); err != nil {
		return err
	}
	for _, name := range sortedKeys(s.Jobs) {
		j := s.Jobs[name]
		for _, ref := range j.refs() {
			if err := s.checkRef(name, &j, ref); err != nil {
				return fmt.Errorf("job %s: ${%s}: %w", name, ref, err)
			}
		}
	}
	return nil
}

func (j *WorkflowJob) validate(all map[string]WorkflowJob) error {
	seen := map[string]bool{}
	for _, n := range j.Needs {
		if _, ok := all[n]; !ok {
			return fmt.Errorf("needs %q: no such job", n)
		}
		if seen[n] {
			return fmt.Errorf("needs %q twice", n)
		}
		seen[n] = true
	}
	switch j.When {
	case "", WhenSuccess, WhenFailure, WhenAlways:
	default:
		return fmt.Errorf("when %q: want success, failure or always", j.When)
	}
	sel, err := ParseSelector(j.If)
	if err != nil {
		return fmt.Errorf("if: %w", err)
	}
	for k := range sel {
		switch head, _, _ := strings.Cut(strings.TrimPrefix(k, "!"), "."); head {
		case "inputs", "run", "workflow", "jobs":
		default:
			return fmt.Errorf("if %q: names inputs, run, workflow or jobs values", k)
		}
	}
	if j.Wait != "" {
		if j.Wait != WaitApproval {
			d, err := time.ParseDuration(j.Wait)
			if err != nil || d <= 0 {
				return fmt.Errorf("wait %q: want approval or a duration like 10m", j.Wait)
			}
		}
		if !reflect.ValueOf(j.JobSpec).IsZero() || len(j.Matrix) > 0 {
			return errors.New("wait: a job that waits runs nothing, so it has no run, matrix or other job fields")
		}
		return nil
	}
	if j.Cancel {
		return errors.New("cancel: set on a Job, not in a workflow")
	}
	if j.Maintenance != nil {
		return errors.New("maintenance requires a standalone Job or Schedule")
	}
	if err := j.JobSpec.validate(); err != nil {
		return err
	}
	n := 1
	for _, k := range sortedKeys(j.Matrix) {
		if !inputRE.MatchString(k) {
			return fmt.Errorf("matrix %q: letters, digits, _ and -", k)
		}
		if len(j.Matrix[k]) == 0 {
			return fmt.Errorf("matrix %s: no values", k)
		}
		n *= len(j.Matrix[k])
		if n > maxMatrix {
			return fmt.Errorf("matrix: more than %d combinations", maxMatrix)
		}
	}
	if j.Parallel < 0 {
		return errors.New("parallel can't be negative")
	}
	if j.Parallel > 0 && len(j.Matrix) == 0 && !j.Every {
		return errors.New("parallel: only with a matrix or every")
	}
	return nil
}

// refs is every ${...} in j that the controller may fill in, and its if's
// keys.
func (j *WorkflowJob) refs() []string {
	out := j.Template.Refs()
	out = append(out, Refs(j.Run.Image)...)
	for i := range j.Sidecars {
		out = append(out, Refs(j.Sidecars[i].Image)...)
	}
	for _, sel := range []Selector{j.Placement.Nodes, j.Placement.Prefer} {
		for _, v := range sel {
			out = append(out, Refs(v)...)
		}
	}
	sel, _ := ParseSelector(j.If)
	for k := range sel {
		out = append(out, strings.TrimPrefix(k, "!"))
	}
	return out
}

// checkRef refuses a reference to what a run won't have: an input nobody
// declared, a matrix key the job doesn't have, or the outputs of a job it
// doesn't need. References it doesn't know are the agent's.
func (s *WorkflowSpec) checkRef(name string, j *WorkflowJob, ref string) error {
	head, rest, _ := strings.Cut(ref, ".")
	switch head {
	case "inputs":
		if _, ok := s.Inputs[rest]; !ok {
			return errors.New("no such input")
		}
	case "matrix":
		if _, ok := j.Matrix[rest]; !ok {
			return errors.New("no such matrix key")
		}
	case "run":
		switch rest {
		case "name", "number", "time":
		default:
			return errors.New("want run.name, run.number or run.time")
		}
	case "workflow":
		if rest != "name" {
			return errors.New("want workflow.name")
		}
	case "jobs":
		other, key, ok := strings.Cut(rest, ".outputs.")
		if !ok || key == "" {
			return errors.New("want jobs.JOB.outputs.KEY")
		}
		o, exists := s.Jobs[other]
		if !exists {
			return errors.New("no such job")
		}
		if !needsOf(s.Jobs, name)[other] {
			return fmt.Errorf("%s isn't among the jobs %s needs", other, name)
		}
		if len(o.Matrix) > 0 || o.Every || o.Wait != "" {
			return fmt.Errorf("%s has no outputs to refer to: a matrix, every or wait job", other)
		}
	}
	return nil
}

// needsOf is every job name needs, directly or through others.
func needsOf(jobs map[string]WorkflowJob, name string) map[string]bool {
	out := map[string]bool{}
	var walk func(string)
	walk = func(n string) {
		for _, x := range jobs[n].Needs {
			if !out[x] {
				out[x] = true
				walk(x)
			}
		}
	}
	walk(name)
	return out
}

// JobOrder lists jobs so each comes after what it needs, by name among
// equals; a cycle is an error.
func JobOrder(jobs map[string]WorkflowJob) ([]string, error) {
	left := map[string]int{}
	users := map[string][]string{}
	for name, j := range jobs {
		left[name] = len(j.Needs)
		for _, n := range j.Needs {
			users[n] = append(users[n], name)
		}
	}
	var ready, out []string
	for name, n := range left {
		if n == 0 {
			ready = append(ready, name)
		}
	}
	for len(ready) > 0 {
		sort.Strings(ready)
		name := ready[0]
		ready = ready[1:]
		out = append(out, name)
		for _, u := range users[name] {
			if left[u]--; left[u] == 0 {
				ready = append(ready, u)
			}
		}
	}
	if len(out) != len(jobs) {
		var stuck []string
		for name, n := range left {
			if n > 0 {
				stuck = append(stuck, name)
			}
		}
		sort.Strings(stuck)
		return nil, fmt.Errorf("jobs %s need each other in a cycle", strings.Join(stuck, ", "))
	}
	return out, nil
}

// Combos is each combination of the matrix's values, keys in order, the
// last key changing fastest; one empty one without a matrix.
func (j *WorkflowJob) Combos() []map[string]string {
	out := []map[string]string{{}}
	for _, k := range sortedKeys(j.Matrix) {
		var next []map[string]string
		for _, c := range out {
			for _, v := range j.Matrix[k] {
				m := make(map[string]string, len(c)+1)
				for a, b := range c {
					m[a] = b
				}
				m[k] = v
				next = append(next, m)
			}
		}
		out = next
	}
	return out
}

// RunName is the name of a workflow's run number n.
func RunName(workflow string, n int) string { return workflow + "-" + strconv.Itoa(n) }

// RunJobName is the name of the Job a run makes for a job's matrix entry
// i (0 without a matrix).
func RunJobName(run, job string, i int) string { return run + "-" + job + "-" + strconv.Itoa(i) }

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Fill replaces each ${ref} known knows and leaves the rest, and $${, for
// the agent. A value's own ${ becomes $${, so it reaches the run as it was
// given: an input can't name a secret.
func Fill(s string, known func(ref string) (string, bool)) string {
	if !strings.Contains(s, "${") {
		return s
	}
	var b strings.Builder
	for {
		i := strings.Index(s, "${")
		if i < 0 {
			b.WriteString(s)
			return b.String()
		}
		if i > 0 && s[i-1] == '$' {
			b.WriteString(s[:i+2])
			s = s[i+2:]
			continue
		}
		end := strings.IndexByte(s[i:], '}')
		if end < 0 {
			b.WriteString(s)
			return b.String()
		}
		ref := strings.TrimSpace(s[i+2 : i+end])
		if v, ok := known(ref); ok {
			b.WriteString(s[:i])
			b.WriteString(strings.ReplaceAll(v, "${", "$${"))
		} else {
			b.WriteString(s[:i+end+1])
		}
		s = s[i+end+1:]
	}
}

// Fill is a copy of j with what known knows filled in: in exec, args,
// images, env, files and placement.
func (j *JobSpec) Fill(known func(ref string) (string, bool)) JobSpec {
	var c JobSpec
	b, _ := json.Marshal(j)
	json.Unmarshal(b, &c)
	f := func(s *string) { *s = Fill(*s, known) }
	runs := []*Run{&c.Run}
	for i := range c.Sidecars {
		runs = append(runs, &c.Sidecars[i].Run)
	}
	for _, r := range runs {
		f(&r.Exec)
		f(&r.Image)
		for i := range r.Args {
			f(&r.Args[i])
		}
		for k, v := range r.Env {
			r.Env[k] = Fill(v, known)
		}
	}
	for k, v := range c.Env {
		c.Env[k] = Fill(v, known)
	}
	for i := range c.Files {
		f(&c.Files[i].Content)
	}
	for _, sel := range []Selector{c.Placement.Nodes, c.Placement.Prefer} {
		for k, v := range sel {
			sel[k] = Fill(v, known)
		}
	}
	return c
}
