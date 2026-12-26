// Package spec is the object model: every object has a kind, a name,
// labels, a spec its writer owns and a status controllers or nodes own.
// Objects come from YAML (strict: unknown fields are errors) and travel
// and rest as JSON.
package spec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

const (
	KindService    = "Service"
	KindJob        = "Job"
	KindSchedule   = "Schedule"
	KindRoute      = "Route"
	KindSecret     = "Secret"
	KindConfig     = "Config"
	KindNode       = "Node"
	KindInstance   = "Instance"
	KindPool       = "Pool"
	KindRepository = "Repository"
	KindWorkflow   = "Workflow"
	KindRun        = "Run"
)

// Kinds are every kind, in the order apply writes them: what others refer
// to comes first.
var Kinds = []string{KindSecret, KindConfig, KindService, KindJob, KindWorkflow, KindSchedule, KindRoute, KindPool, KindRepository, KindNode, KindRun, KindInstance}

// Applied are the kinds people write with apply; the cluster writes the
// rest.
var Applied = []string{KindSecret, KindConfig, KindService, KindJob, KindWorkflow, KindSchedule, KindRoute, KindPool, KindRepository}

// GitKinds is the inventory both drift and checked apply compare. Never
// import credentials, start one-off jobs, provision machines or change
// the source of the inventory from Git.
var GitKinds = []string{KindService, KindConfig, KindRoute, KindSchedule, KindWorkflow}

var gitID = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)

// ValidGitID accepts full Git object IDs, not refs, abbreviations or rev expressions.
func ValidGitID(id string) bool { return gitID.MatchString(id) }

// KnownKind returns the canonical spelling of a kind, accepting any case
// and plurals ("services", "svc" too).
func KnownKind(s string) (string, bool) {
	l := strings.ToLower(s)
	short := map[string]string{"svc": KindService, "sched": KindSchedule, "inst": KindInstance, "cfg": KindConfig, "wf": KindWorkflow}
	if k, ok := short[l]; ok {
		return k, true
	}
	for _, k := range Kinds {
		kl := strings.ToLower(k)
		if l == kl || l == Plural(k) {
			return k, true
		}
	}
	return "", false
}

// Plural is the lowercase inventory name for a canonical kind.
func Plural(kind string) string {
	if kind == KindRepository {
		return "repositories"
	}
	return strings.ToLower(kind) + "s"
}

// Meta is what every object has.
type Meta struct {
	Kind   string            `json:"kind"`
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
	// Owner is "Kind/name" of the object that made this one; it goes
	// when its owner does.
	Owner string `json:"owner,omitempty"`
	// Set names the apply set this object came from, for --prune.
	Set string `json:"set,omitempty"`
	// Checked sync records the caller's source. A rollback must not let a
	// running reconciler put the failed spec straight back.
	GitCommit string `json:"gitCommit,omitempty"`
	GitHold   bool   `json:"gitHold,omitempty"`
	// Only the preview endpoint sets this, never labels or ordinary apply.
	PreviewUntil time.Time `json:"previewUntil,omitzero"`
	// UID is the store index the object was created at: an object deleted
	// and made again under the same name has another.
	UID uint64 `json:"uid,omitempty"`
	// Version is the store index of the object's last write; writes can
	// require it to be unchanged.
	Version uint64 `json:"version,omitempty"`
	// Generation counts changes to the spec.
	Generation uint64    `json:"generation,omitempty"`
	Created    time.Time `json:"created,omitzero"`
	Updated    time.Time `json:"updated,omitzero"`
}

// Ref is "Kind/name".
func (m *Meta) Ref() string { return m.Kind + "/" + m.Name }

// Revision is an earlier spec, kept for rollback.
type Revision struct {
	Generation uint64          `json:"generation"`
	Time       time.Time       `json:"time"`
	Spec       json.RawMessage `json:"spec"`
}

// Object is any object, its spec and status left as JSON.
type Object struct {
	Meta
	Spec    json.RawMessage `json:"spec,omitempty"`
	Status  json.RawMessage `json:"status,omitempty"`
	History []Revision      `json:"history,omitempty"`
}

// Clone copies o deeply enough that changing the copy's fields or maps
// leaves o alone; the JSON is never changed in place.
func (o *Object) Clone() *Object {
	c := *o
	if o.Labels != nil {
		c.Labels = make(map[string]string, len(o.Labels))
		for k, v := range o.Labels {
			c.Labels[k] = v
		}
	}
	c.History = slices.Clone(o.History)
	return &c
}

// Typed is an object with its spec and status decoded.
type Typed[S, T any] struct {
	Meta
	Spec    S          `json:"spec"`
	Status  T          `json:"status"`
	History []Revision `json:"history,omitempty"`
}

type (
	Service    = Typed[ServiceSpec, ServiceStatus]
	Job        = Typed[JobSpec, JobStatus]
	Schedule   = Typed[ScheduleSpec, ScheduleStatus]
	Route      = Typed[RouteSpec, RouteStatus]
	Secret     = Typed[SecretSpec, struct{}]
	Config     = Typed[ConfigSpec, struct{}]
	Repository = Typed[RepositorySpec, struct{}]
	Node       = Typed[NodeSpec, NodeStatus]
	Instance   = Typed[InstanceSpec, InstanceStatus]
	Workflow   = Typed[WorkflowSpec, WorkflowStatus]
	// WorkflowRun is a Run: the name Run is a process's.
	WorkflowRun = Typed[WorkflowRunSpec, WorkflowRunStatus]
)

// Decode turns an object into its typed form.
func Decode[S, T any](o *Object) (*Typed[S, T], error) {
	t := &Typed[S, T]{Meta: o.Meta, History: o.History}
	if len(o.Spec) > 0 {
		if err := json.Unmarshal(o.Spec, &t.Spec); err != nil {
			return nil, fmt.Errorf("%s spec: %w", o.Ref(), err)
		}
	}
	if len(o.Status) > 0 && string(o.Status) != "null" {
		if err := json.Unmarshal(o.Status, &t.Status); err != nil {
			return nil, fmt.Errorf("%s status: %w", o.Ref(), err)
		}
	}
	return t, nil
}

// Object turns a typed object back into JSON.
func (t *Typed[S, T]) Object() *Object {
	spec, _ := json.Marshal(t.Spec)
	status, _ := json.Marshal(t.Status)
	if string(status) == "{}" {
		status = nil
	}
	return &Object{Meta: t.Meta, Spec: spec, Status: status, History: t.History}
}

// SpecJSON is the spec alone, for writes that keep the status.
func (t *Typed[S, T]) SpecJSON() json.RawMessage {
	b, _ := json.Marshal(t.Spec)
	return b
}

// StatusJSON is the status alone.
func (t *Typed[S, T]) StatusJSON() json.RawMessage {
	b, _ := json.Marshal(t.Status)
	return b
}

var nameRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// ValidName reports whether s works as an object name: a DNS label, since
// names show up in DNS.
func ValidName(s string, max int) error {
	if len(s) == 0 || len(s) > max || !nameRE.MatchString(s) {
		return fmt.Errorf("name %q: want lower-case letters, digits and -, up to %d long", s, max)
	}
	return nil
}

var labelRE = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_./]*[A-Za-z0-9])?$`)

// ValidLabelKey accepts the same keys for placement and diagnostic queries.
func ValidLabelKey(k string) bool { return len(k) <= 63 && labelRE.MatchString(k) }

func validLabels(m map[string]string) error {
	for k, v := range m {
		if !ValidLabelKey(k) {
			return fmt.Errorf("label %q: letters, digits, -, _, . and /", k)
		}
		if v != "" && (len(v) > 63 || !labelRE.MatchString(v)) {
			return fmt.Errorf("label %s=%q: letters, digits, -, _, . and /", k, v)
		}
	}
	return nil
}

// Selector matches labels: every key must be present with that value; a
// value of "*" only needs the key, and a key starting with ! must be
// missing.
type Selector map[string]string

// ParseSelector reads "a=b,c=*,!d".
func ParseSelector(s string) (Selector, error) {
	sel := Selector{}
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if k, ok := strings.CutPrefix(part, "!"); ok {
			sel["!"+k] = ""
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			k, v = part, "*"
		}
		if k == "" {
			return nil, fmt.Errorf("selector %q", s)
		}
		sel[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return sel, nil
}

func (s Selector) Matches(labels map[string]string) bool {
	for k, want := range s {
		if missing, ok := strings.CutPrefix(k, "!"); ok {
			if _, has := labels[missing]; has {
				return false
			}
			continue
		}
		got, has := labels[k]
		if !has || (want != "*" && got != want) {
			return false
		}
	}
	return true
}

func (s Selector) String() string {
	var parts []string
	for k, v := range s {
		switch {
		case strings.HasPrefix(k, "!"):
			parts = append(parts, k)
		case v == "*":
			parts = append(parts, k)
		default:
			parts = append(parts, k+"="+v)
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// Duration reads "10s", "5m" or "1h30m" from YAML and JSON and writes
// the same.
type Duration time.Duration

func (d Duration) D() time.Duration { return time.Duration(d) }

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	if s, ok := jsonString(b); ok {
		return d.parse(s)
	}
	var n int64
	if json.Unmarshal(b, &n) == nil {
		*d = Duration(n)
		return nil
	}
	var s string
	return json.Unmarshal(b, &s) // for its error
}

// jsonString is b as a string when b is a JSON string. The types that
// take a string or something else ask it first, so the something else
// (what stored specs hold) doesn't cost a failed decode.
func jsonString(b []byte) (string, bool) {
	b = bytes.TrimSpace(b)
	if len(b) < 2 || b[0] != '"' {
		return "", false
	}
	// No escapes and nothing json would replace: the bytes are the string.
	plain := b[len(b)-1] == '"'
	for _, c := range b[1 : len(b)-1] {
		if c == '\\' || c == '"' || c < 0x20 || c >= 0x80 {
			plain = false
			break
		}
	}
	if plain {
		return string(b[1 : len(b)-1]), true
	}
	var s string
	if json.Unmarshal(b, &s) != nil {
		return "", false
	}
	return s, true
}

func (d *Duration) UnmarshalText(b []byte) error { return d.parse(string(b)) }

func (d *Duration) parse(s string) error {
	if s == "" {
		*d = 0
		return nil
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("duration %q: want something like 10s, 5m or 1h", s)
	}
	*d = Duration(v)
	return nil
}
