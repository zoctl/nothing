package spec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"
)

// document is one YAML document as written.
type document struct {
	Kind   string    `json:"kind"`
	Name   string    `json:"name"`
	Labels StringMap `json:"labels,omitempty"`
	Spec   any       `json:"spec"`
}

// ParseYAML reads every document in data (separated by ---), checks each
// strictly, and returns them with defaults filled in.
func ParseYAML(data []byte) ([]*Object, error) {
	var p YAMLParser
	return p.Parse(data)
}

// YAMLParser shares the workflow expansion limit across files in one
// invocation. Definitions themselves never cross document boundaries.
type YAMLParser struct {
	variantBytes int
}

func (p *YAMLParser) Parse(data []byte) ([]*Object, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var out []*Object
	for n := 1; ; n++ {
		var raw any
		err := dec.Decode(&raw)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, fmt.Errorf("document %d: %w", n, err)
		}
		if raw == nil {
			continue // an empty document
		}
		if doc, ok := raw.(map[string]any); ok {
			if variants, present := doc["variants"]; present {
				workflows, err := p.workflowVariants(doc, variants)
				if err != nil {
					return nil, fmt.Errorf("document %d: %w", n, err)
				}
				out = append(out, workflows...)
				continue
			}
		}
		o, err := parseDoc(raw)
		if err != nil {
			return nil, fmt.Errorf("document %d: %w", n, err)
		}
		out = append(out, o)
	}
}

// ParseJSON reads one object as the API carries it.
func ParseJSON(data []byte) (*Object, error) {
	var raw any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	return parseDoc(raw)
}

func parseDoc(raw any) (*Object, error) {
	b, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("not representable as JSON: %w", err)
	}
	var d document
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return nil, cleanErr(err)
	}
	kind, ok := KnownKind(d.Kind)
	if !ok {
		return nil, fmt.Errorf("kind %q: want one of %s", d.Kind, strings.Join(Applied, ", "))
	}
	if !isApplied(kind) {
		return nil, fmt.Errorf("%s objects are written by the cluster, not applied", kind)
	}
	o := &Object{Meta: Meta{Kind: kind, Name: d.Name, Labels: map[string]string(d.Labels)}}
	if kind == KindRepository {
		fields, _ := raw.(map[string]any)
		if err := checkRepositoryFields(fields, "kind", "name", "labels", "spec"); err != nil {
			return nil, fmt.Errorf("Repository: %w", err)
		}
		labels, _ := fields["labels"].(map[string]any)
		for k, v := range labels {
			if v == nil {
				return nil, fmt.Errorf("Repository: label %q can't be null", k)
			}
		}
	}
	switch kind {
	case KindWorkflow, KindJob, KindService, KindSchedule:
		if err := checkDedicatedWorker(kind, d.Spec); err != nil {
			return nil, fmt.Errorf("%s: %w", o.Ref(), err)
		}
	}
	if kind == KindService {
		fields, _ := d.Spec.(map[string]any)
		for k, value := range fields {
			if strings.EqualFold(k, "autoscale") {
				policy, ok := value.(map[string]any)
				if k != "autoscale" || !ok {
					return nil, errors.New("expected an autoscale policy")
				}
				for key, v := range policy {
					switch key {
					case "min", "max", "mode", "scaleDownDelay", "scaleDownWindow", "metrics", "schedules":
					case "maxGrowth", "cpu":
						if fmt.Sprint(v) == "0" {
							return nil, fmt.Errorf("autoscale.%s must be positive", key)
						}
					default:
						return nil, errors.New("unknown autoscale field")
					}
					if v == nil {
						return nil, fmt.Errorf("autoscale.%s can't be null", key)
					}
				}
			}
		}
	}
	if kind == KindPool {
		fields, _ := d.Spec.(map[string]any)
		for k, value := range fields {
			if value == nil && (strings.EqualFold(k, "hourlyBudget") || strings.EqualFold(k, "maxGrowth")) {
				return nil, fmt.Errorf("%s can't be null", k)
			}
		}
	}
	if kind == KindRoute {
		fields, _ := d.Spec.(map[string]any)
		for k, raw := range fields {
			if strings.EqualFold(k, "canarySteps") {
				if _, percent := fields["canaryPercent"]; percent || raw == nil {
					return nil, errors.New("use nonempty canarySteps instead of canaryPercent")
				}
				if err := checkCanaryFields(raw); err != nil {
					return nil, err
				}
			}
			if strings.EqualFold(k, "canaryMetrics") {
				m, ok := raw.(map[string]any)
				if !ok {
					return nil, errors.New("canaryMetrics must be an object")
				}
				for name, v := range m {
					if v == nil {
						return nil, fmt.Errorf("canaryMetrics: %s can't be null", name)
					}
					if strings.EqualFold(name, "progressDeadline") {
						text, _ := v.(string)
						if d, err := time.ParseDuration(text); err != nil || d <= 0 {
							return nil, errors.New("canaryMetrics.progressDeadline must be a positive duration like 10m")
						}
					}
					if strings.EqualFold(name, "maxP99") {
						if _, ok := v.(string); !ok {
							return nil, errors.New("maxP99 must be a duration like 500ms")
						}
					}
				}
			}
			if strings.EqualFold(k, "grpc") && raw == nil {
				return nil, errors.New("grpc must be a boolean")
			}
			if strings.EqualFold(k, "health") {
				fields, ok := raw.(map[string]any)
				if !ok {
					return nil, errors.New("route health must be an object")
				}
				for name, v := range fields {
					if _, ok := v.(string); !ok {
						return nil, fmt.Errorf("route health: %s must be a string", name)
					}
				}
			}
			if !strings.EqualFold(k, "limits") {
				continue
			}
			limits, ok := raw.(map[string]any)
			if !ok {
				return nil, errors.New("route limits must be an object")
			}
			for name, v := range limits {
				if v == nil {
					return nil, fmt.Errorf("route limits: %s can't be null", name)
				}
				if strings.EqualFold(name, "backendTimeout") || strings.EqualFold(name, "openFor") {
					s, _ := v.(string)
					if d, err := time.ParseDuration(s); err != nil || d <= 0 {
						return nil, fmt.Errorf("%s must be a positive duration like 5s", name)
					}
				}
			}
		}
		if _, present := fields["canaryPercent"]; present && fields["canaryService"] == nil {
			return nil, errors.New("canaryPercent requires canaryService")
		}
	}
	specJSON, _ := json.Marshal(d.Spec)
	if d.Spec == nil {
		specJSON = []byte("{}")
	}
	o.Spec = specJSON
	if err := Check(o); err != nil {
		return nil, err
	}
	return o, nil
}

var errWorkerTemplate = errors.New("dedicatedWorker: set on a Workflow, not a template")

// Check presence before decoding: false and null would both look like an
// omitted template field, and null on a Workflow would allow shared nodes.
func checkDedicatedWorker(kind string, raw any) error {
	fields, _ := raw.(map[string]any)
	for k, v := range fields {
		switch {
		case strings.EqualFold(k, "dedicatedWorker"):
			if kind != KindWorkflow {
				return errWorkerTemplate
			}
			if _, ok := v.(bool); !ok || k != "dedicatedWorker" {
				return errors.New("use the exact field name dedicatedWorker with a boolean value")
			}
		case kind == KindSchedule && strings.EqualFold(k, "job"):
			if err := checkDedicatedWorker(KindJob, v); err != nil {
				return err
			}
		case kind == KindWorkflow && strings.EqualFold(k, "jobs"):
			jobs, _ := v.(map[string]any)
			for name, job := range jobs {
				if err := checkDedicatedWorker(KindJob, job); err != nil {
					return fmt.Errorf("job %s: %w", name, err)
				}
			}
		}
	}
	return nil
}

// A blank manual flag or final window would silently skip a check if
// decoded as the zero value. Match field names as encoding/json does.
func checkCanaryFields(raw any) error {
	steps, _ := raw.([]any)
	for i, entry := range steps {
		step, _ := entry.(map[string]any)
		for name, value := range step {
			if strings.EqualFold(name, "manual") && value == nil {
				return errors.New("canarySteps manual must be true or false")
			}
			if i == len(steps)-1 && strings.EqualFold(name, "observe") {
				text, _ := value.(string)
				if d, err := time.ParseDuration(text); err != nil || d <= 0 {
					return errors.New("final canarySteps observe must be a positive duration like 1m")
				}
			}
		}
	}
	return nil
}

func isApplied(kind string) bool {
	for _, k := range Applied {
		if k == kind {
			return true
		}
	}
	return false
}

// cleanErr turns encoding/json's messages into ones about the YAML.
func cleanErr(err error) error {
	s := err.Error()
	s = strings.TrimPrefix(s, "json: ")
	s = strings.ReplaceAll(s, "Go struct field ", "")
	s = strings.ReplaceAll(s, "Go value of type ", "")
	return errors.New(s)
}

// Check decodes o's spec strictly into its kind's type, fills in
// defaults, validates it and stores the result back in o.Spec.
func Check(o *Object) error {
	if err := ValidName(o.Name, maxName(o.Kind)); err != nil {
		return fmt.Errorf("%s: %w", o.Kind, err)
	}
	if err := validLabels(o.Labels); err != nil {
		return fmt.Errorf("%s: %w", o.Ref(), err)
	}
	var target any
	var validate func() error
	switch o.Kind {
	case KindService:
		s := &ServiceSpec{}
		target, validate = s, func() error {
			if s.Autoscale != nil && o.Labels["gitset"] != "" {
				return errors.New("autoscale conflicts with Git ownership")
			}
			if a := s.Placement.Affinity; a != nil && a.Service == o.Name {
				return errors.New("placement.affinity must name another Service")
			}
			return s.validate()
		}
	case KindJob:
		s := &JobSpec{}
		target, validate = s, func() error { return s.validate() }
	case KindSchedule:
		s := &ScheduleSpec{}
		target, validate = s, func() error { return s.validate() }
	case KindRoute:
		s := &RouteSpec{}
		target, validate = s, func() error { return s.validate() }
	case KindSecret:
		s := &SecretSpec{}
		target, validate = s, func() error { return validKeys(s.Data) }
	case KindConfig:
		s := &ConfigSpec{}
		target, validate = s, func() error { return validKeys(s.Data) }
	case KindPool:
		s := &PoolSpec{}
		target, validate = s, func() error { return s.validate() }
	case KindRepository:
		if _, present := o.Labels["gitset"]; present {
			return fmt.Errorf("%s: a Repository can't have a gitset label", o.Ref())
		}
		s := &RepositorySpec{}
		target, validate = s, s.validate
	case KindWorkflow:
		if len(o.Spec) > maxWorkflowSpec {
			return fmt.Errorf("%s: a spec of %d KiB, more than %d", o.Ref(), len(o.Spec)>>10, maxWorkflowSpec>>10)
		}
		s := &WorkflowSpec{}
		target, validate = s, func() error { return s.validate() }
	case KindRun:
		target, validate = &WorkflowRunSpec{}, func() error { return nil }
	case KindNode:
		target, validate = &NodeSpec{}, func() error { return nil }
	case KindInstance:
		target, validate = &InstanceSpec{}, func() error { return nil }
	default:
		return fmt.Errorf("unknown kind %q", o.Kind)
	}
	spec := o.Spec
	if len(spec) == 0 {
		spec = []byte("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(spec))
	dec.DisallowUnknownFields()
	if err := dec.Decode(target); err != nil {
		return fmt.Errorf("%s spec: %w", o.Ref(), cleanErr(err))
	}
	if err := validate(); err != nil {
		return fmt.Errorf("%s: %w", o.Ref(), err)
	}
	b, err := json.Marshal(target)
	if err != nil {
		return err
	}
	o.Spec = b
	return nil
}

// maxName leaves room for what the cluster appends: instance names are
// the service's plus "-" and up to 8 more.
func maxName(kind string) int {
	switch kind {
	case KindService, KindJob, KindRepository:
		return 50
	case KindSchedule:
		return 40 // its jobs add -<unix time>
	case KindWorkflow:
		return MaxWorkflowName
	}
	return 63
}

var keyRE = regexp.MustCompile(`^[A-Za-z0-9_][-A-Za-z0-9_.]*$`)

func validKeys(m StringMap) error {
	for k := range m {
		if !keyRE.MatchString(k) {
			return fmt.Errorf("key %q: letters, digits, _, - and .", k)
		}
	}
	return nil
}

var envRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func (t *Template) validate(job bool) error {
	if p := t.Partition; p != nil {
		if job || t.Offline {
			return errors.New("partition requires a Service without offline recovery")
		}
		if p.StopAfter.D() < time.Second {
			return errors.New("partition.stopAfter must be at least 1s")
		}
	}
	if t.Offline {
		if job || t.Run.RuntimeOf() != RuntimeExec || len(t.Run.Fetch) > 0 || len(t.Sidecars) > 0 || len(t.Volumes) > 0 || len(t.Roles) > 0 {
			return errors.New("offline requires a local exec Service without fetch, volumes, roles or sidecars")
		}
		for _, ref := range t.Refs() {
			if _, _, _, ok := SourceOf(ref); ok {
				return errors.New("offline can't depend on Secrets or Configs")
			}
		}
	}
	if t.DedicatedWorker {
		return errWorkerTemplate
	}
	if t.Workspace != "" || t.WorkspaceUID != 0 {
		return errors.New("workspace: a workflow's, set with workspace: true")
	}
	runs := map[string]*Run{"main": &t.Run}
	if err := t.Run.validate("run"); err != nil {
		return err
	}
	for i := range t.Sidecars {
		s := &t.Sidecars[i]
		if err := ValidName(s.Name, 30); err != nil {
			return fmt.Errorf("sidecar: %w", err)
		}
		if runs[s.Name] != nil {
			return fmt.Errorf("sidecar %q: name taken", s.Name)
		}
		runs[s.Name] = &s.Run
		if err := s.Run.validate("sidecar " + s.Name); err != nil {
			return err
		}
	}
	ports, static := map[string]bool{}, map[int]bool{}
	for _, p := range t.Ports {
		if err := ValidName(p.Name, 15); err != nil {
			return fmt.Errorf("port: %w", err)
		}
		if ports[p.Name] {
			return fmt.Errorf("port %q twice", p.Name)
		}
		ports[p.Name] = true
		if p.Port < 0 || p.Port > 65535 || p.To < 0 || p.To > 65535 {
			return fmt.Errorf("port %q: out of range", p.Name)
		}
		if p.Port > 0 {
			if static[p.Port] {
				return fmt.Errorf("port %q: port %d twice", p.Name, p.Port)
			}
			static[p.Port] = true
		}
	}
	for k := range t.Env {
		if !envRE.MatchString(k) {
			return fmt.Errorf("env %q: letters, digits and _", k)
		}
	}
	for _, r := range runs {
		for k := range r.Env {
			if !envRE.MatchString(k) {
				return fmt.Errorf("env %q: letters, digits and _", k)
			}
		}
	}
	seen := map[string]bool{}
	for _, f := range t.Files {
		if err := relPath(f.Path); err != nil {
			return fmt.Errorf("file %w", err)
		}
		if seen[path.Clean(f.Path)] {
			return fmt.Errorf("file %q twice", f.Path)
		}
		seen[path.Clean(f.Path)] = true
		if f.Mode != "" {
			if m, err := strconv.ParseUint(f.Mode, 8, 32); err != nil || m > 0o7777 {
				return fmt.Errorf("file %q: mode %q isn't an octal mode like 0640", f.Path, f.Mode)
			}
		}
		switch {
		case f.OnChange == "", f.OnChange == "restart", f.OnChange == "none":
		case KnownSignal(f.OnChange):
		default:
			return fmt.Errorf("file %q: onChange %q: want restart, none or one of %s", f.Path, f.OnChange, strings.Join(Signals, ", "))
		}
	}
	for _, m := range t.Volumes {
		if m.Volume == "" || !strings.HasPrefix(m.Path, "/") {
			return fmt.Errorf("volume %q: needs a volume and an absolute path", m.Volume)
		}
	}
	probes := map[string]*Probe{"ready": t.Ready, "alive": t.Alive}
	for role, p := range t.Roles {
		if err := ValidName(role, 63); err != nil {
			return fmt.Errorf("roles: %w", err)
		}
		if p == nil {
			return fmt.Errorf("roles.%s: a probe", role)
		}
		probes["roles."+role] = p
	}
	if job && len(t.Roles) > 0 {
		return errors.New("roles: only services have them")
	}
	for name, p := range probes {
		if p == nil {
			continue
		}
		if (p.HTTP == "") == !p.TCP {
			return fmt.Errorf("%s: set http (a path) or tcp: true", name)
		}
		if p.HTTP != "" && !strings.HasPrefix(p.HTTP, "/") {
			return fmt.Errorf("%s: http is a path starting with /", name)
		}
		if p.Port == "" {
			if len(t.Ports) == 0 {
				return fmt.Errorf("%s: no ports to probe", name)
			}
			p.Port = t.Ports[0].Name
		}
		if !ports[p.Port] {
			return fmt.Errorf("%s: no port %q", name, p.Port)
		}
		if p.Every < 0 || p.Timeout < 0 || p.Grace < 0 || p.Failures < 0 {
			return fmt.Errorf("%s: every, timeout, grace and failures can't be negative", name)
		}
		if p.Every == 0 {
			p.Every = Duration(10 * time.Second)
		}
		if p.Timeout == 0 {
			p.Timeout = Duration(2 * time.Second)
		}
		if p.Failures == 0 {
			p.Failures = 3
		}
	}
	if job && t.Alive != nil {
		return errors.New("alive: jobs restart by retries, not probes")
	}
	switch t.Placement.Spread {
	case "", "node":
	default:
		return fmt.Errorf("placement.spread %q: want node or nothing", t.Placement.Spread)
	}
	switch t.Placement.Strategy {
	case "", "balanced", "binpack":
	default:
		return fmt.Errorf("placement.strategy %q: want balanced or binpack", t.Placement.Strategy)
	}
	if a := t.Placement.Affinity; a != nil {
		if err := ValidName(a.Service, maxName(KindService)); err != nil {
			return fmt.Errorf("placement.affinity.service: %w", err)
		}
		if a.Mode != "near" && a.Mode != "avoid" {
			return errors.New("placement.affinity.mode must be near or avoid")
		}
	}
	if rules := t.Placement.Topology; rules != nil {
		if job || len(rules) == 0 || len(rules) > 8 {
			return errors.New("placement.topology requires 1 to 8 Service spread rules")
		}
		seen := map[string]bool{}
		for _, r := range rules {
			if !ValidLabelKey(r.Key) || seen[r.Key] || slices.Contains(t.Placement.DomainKeys(), r.Key) {
				return fmt.Errorf("placement.topology: invalid or repeated key %q", r.Key)
			}
			seen[r.Key] = true
			if len(r.Values) < 2 || len(r.Values) > 32 || r.MaxSkew < 1 || r.MaxSkew > 10000 {
				return fmt.Errorf("placement.topology %s: need 2 to 32 values and maxSkew from 1 to 10000", r.Key)
			}
			for i, value := range r.Values {
				if !ValidLabelKey(value) || slices.Contains(r.Values[:i], value) {
					return fmt.Errorf("placement.topology %s: invalid or repeated value %q", r.Key, value)
				}
			}
		}
	}
	if keys := t.Placement.FailureDomains; keys != nil {
		if t.Placement.FailureDomain != "" || len(keys) == 0 || len(keys) > 8 {
			return errors.New("placement.failureDomains requires 1 to 8 labels without failureDomain")
		}
		for i, key := range keys {
			if !ValidLabelKey(key) || slices.Contains(keys[:i], key) {
				return fmt.Errorf("placement.failureDomains: invalid or repeated label %q", key)
			}
		}
	} else if key := t.Placement.FailureDomain; key != "" && !ValidLabelKey(key) {
		return fmt.Errorf("placement.failureDomain: invalid label %q", key)
	}
	if err := validLabels(t.Labels); err != nil {
		return err
	}
	if t.Stop != nil && t.Stop.Signal != "" && !KnownSignal(t.Stop.Signal) {
		return fmt.Errorf("stop.signal %q: want one of %s", t.Stop.Signal, strings.Join(Signals, ", "))
	}
	if t.Stop != nil && t.Stop.Timeout < 0 {
		return errors.New("stop.timeout can't be negative")
	}
	if s := t.Stop; s != nil && s.Drained != nil {
		if s.Drain == 0 {
			return errors.New("stop.drained requires stop.drain")
		}
		if !ports[s.Drained.Port] {
			return errors.New("stop.drained.port must name a workload port")
		}
		if !validHealthPath(s.Drained.HTTP) {
			return errors.New("stop.drained.http must be a clean absolute path like /drained")
		}
	}
	if s := t.Stop; s != nil && s.Drain != 0 {
		if job || t.Offline || t.Partition != nil {
			return errors.New("stop.drain needs a Service without offline recovery or partition")
		}
		if s.Drain.D() < time.Second || s.Drain.D() > 5*time.Minute {
			return errors.New("stop.drain must be between 1s and 5m")
		}
	}
	return t.Resources.validate()
}

func (r *Resources) validate() error {
	if r == nil {
		return nil
	}
	if r.CPU < 0 || r.Memory < 0 {
		return errors.New("resources: cpu and memory can't be negative")
	}
	if r.Disk < 0 || r.IOPS < 0 {
		return errors.New("resources: disk and iops can't be negative")
	}
	l := r.Limit
	if l == nil {
		return nil
	}
	switch {
	case l.CPU < 0 || l.Memory < 0:
		return errors.New("resources.limit: cpu and memory can't be negative")
	case l.CPU > 0 && l.CPU < 10:
		return errors.New("resources.limit.cpu: 10 millicores at least")
	case l.CPU > 0 && l.CPU < r.CPU:
		return fmt.Errorf("resources.limit.cpu %d is under the %d reserved", l.CPU, r.CPU)
	case l.Memory > 0 && l.Memory < r.Memory:
		return fmt.Errorf("resources.limit.memory %d is under the %d reserved", l.Memory, r.Memory)
	}
	return nil
}

func (r *Run) validate(what string) error {
	switch r.Runtime {
	case "", RuntimeExec, RuntimeContainerd, RuntimeContainer:
	default:
		return fmt.Errorf("%s: runtime %q: want exec, containerd or container", what, r.Runtime)
	}
	if r.Runtime == RuntimeExec && r.Image != "" {
		return fmt.Errorf("%s: an image needs a container runtime", what)
	}
	if r.Image == "" && r.Exec == "" {
		return fmt.Errorf("%s: set exec (a command) or image", what)
	}
	if r.Image == "" && r.Runtime != "" && r.Runtime != RuntimeExec {
		return fmt.Errorf("%s: runtime %s needs an image", what, r.Runtime)
	}
	if _, err := SplitCommand(r.Exec); err != nil {
		return fmt.Errorf("%s: exec: %w", what, err)
	}
	for _, f := range r.Fetch {
		if !strings.HasPrefix(f.URL, "https://") && !strings.HasPrefix(f.URL, "http://") && !strings.HasPrefix(f.URL, "file://") {
			return fmt.Errorf("%s: fetch %q: http, https or file URLs", what, f.URL)
		}
		if f.To != "" {
			if err := relPath(f.To); err != nil {
				return fmt.Errorf("%s: fetch to %w", what, err)
			}
		}
		if f.As != "" && (f.Unpack || strings.ContainsAny(f.As, `/\`) || f.As == "." || f.As == "..") {
			return fmt.Errorf("%s: fetch as %q: a plain file name, and not with unpack", what, f.As)
		}
	}
	return nil
}

// Signals are the ones a run can be stopped or told of a change with.
var Signals = []string{"SIGHUP", "SIGINT", "SIGQUIT", "SIGKILL", "SIGTERM", "SIGUSR1", "SIGUSR2"}

// KnownSignal is false for a name the nodes would have to guess at: they
// take what they don't know for SIGTERM, so a typo in onChange would stop
// the run on every change.
func KnownSignal(s string) bool { return slices.Contains(Signals, s) }

func relPath(p string) error {
	if p == "" || filepath.IsAbs(p) || path.IsAbs(p) {
		return fmt.Errorf("%q: want a path relative to the instance directory", p)
	}
	c := path.Clean(p)
	if c == ".." || strings.HasPrefix(c, "../") {
		return fmt.Errorf("%q leaves the instance directory", p)
	}
	return nil
}

func (s *ServiceSpec) validate() error {
	if s.Autoscale != nil {
		if err := s.Autoscale.Validate(s); err != nil {
			return err
		}
	}
	if err := s.Template.validate(false); err != nil {
		return err
	}
	switch s.PriorityClass {
	case "", "high", "normal", "low":
	default:
		return errors.New("priorityClass must be high, normal or low")
	}
	if s.Preemptible {
		if s.PriorityClass != "low" || s.MinAvailable < 1 {
			return errors.New("preemptible requires priorityClass low and a positive minAvailable")
		}
		if s.Every || s.Stable || s.Offline || len(s.Roles) != 0 || len(s.Volumes) != 0 || s.Rollout != nil && s.Rollout.Guard != nil {
			return errors.New("preemptible conflicts with every, stable, offline, roles, volumes or rollout.guard")
		}
	}
	if s.Resources.ReservesStorage() && (s.Stable || s.Offline) {
		return errors.New("resources: disk and iops conflict with stable or offline")
	}
	if len(s.Placement.Avoid) != 0 && (s.Every || s.Stable || s.Offline) {
		return errors.New("placement.avoid conflicts with every, stable or offline")
	}
	if len(s.Placement.Topology) > 0 && (s.Every || s.Stable || s.Offline || s.Rebalance != nil) {
		return errors.New("placement.topology conflicts with every, stable, offline or rebalance")
	}
	if s.Offline {
		name := s.Placement.Nodes["name"]
		surge, _, _ := s.RolloutPolicy()
		if s.Stable || !s.Every && (name == "" || name == "*" || s.ReplicaCount() > 1 || surge != 0) {
			return errors.New("offline requires every or a single name-pinned replica with surge: 0, never stable")
		}
	}
	if s.Every && s.Placement.Affinity != nil {
		return errors.New("placement.affinity conflicts with every: one instance per node")
	}
	if s.Every && len(s.Placement.DomainKeys()) != 0 {
		return errors.New("placement.failureDomain conflicts with every: one instance per node")
	}
	if s.Stable && len(s.Placement.DomainKeys()) != 0 {
		return errors.New("placement.failureDomain conflicts with stable: each ordinal is pinned to its node")
	}
	if s.Every && (s.Replicas != nil || s.Stable) {
		return errors.New("every runs one per node: drop replicas and stable")
	}
	if s.ReplicaCount() < 0 {
		return errors.New("replicas can't be negative")
	}
	if s.Every && s.MinAvailable != 0 {
		return errors.New("minAvailable requires a fixed replica count, not every")
	}
	if s.MinAvailable < 0 || s.MinAvailable > s.ReplicaCount() {
		return errors.New("minAvailable must be between 0 and replicas")
	}
	surge, unavail, _ := s.RolloutPolicy()
	if b := s.Rebalance; b != nil {
		if b.MinGain < 1 || b.MinGain > 100 {
			return errors.New("rebalance.minGain must be between 1 and 100 percentage points")
		}
		if r := s.Resources; s.Placement.Strategy != "balanced" || r == nil || r.CPU == 0 && r.Memory == 0 && !r.ReservesStorage() {
			return errors.New("rebalance requires placement.strategy balanced and a resource reservation")
		}
		if key := b.WhenHigh; key != "" {
			if !slices.Contains(s.Placement.Avoid, key) {
				return errors.New("rebalance.whenHigh must name a condition in placement.avoid")
			}
			r := s.Resources
			if key == "cpuPressure" && r.CPU == 0 || key == "memoryPressure" && r.Memory == 0 ||
				key == "diskPressure" && r.Disk == 0 || key == "ioPressure" && r.IOPS == 0 {
				return errors.New("rebalance.whenHigh requires a reservation for the same resource")
			}
		}
		if s.Every || s.Stable || s.Offline || len(s.Volumes) != 0 || len(s.Roles) != 0 || len(s.Placement.DomainKeys()) != 0 || surge < 1 {
			return errors.New("rebalance requires fixed replicas and surge, without every, stable, offline, volumes, roles or failureDomain")
		}
	}
	if surge < 0 || unavail < 0 {
		return errors.New("rollout: surge and unavailable can't be negative")
	}
	if surge == 0 && unavail == 0 {
		return errors.New("rollout: surge and unavailable can't both be 0, nothing could move")
	}
	if s.Rollout != nil && s.Rollout.MinReady < 0 {
		return errors.New("rollout: minReady can't be negative")
	}
	if s.Rollout != nil && s.Rollout.Guard != nil {
		g := s.Rollout.Guard
		if s.Every || s.ReplicaCount() < 1 {
			return errors.New("rollout.guard requires a fixed, positive replica count")
		}
		if g.Observe < 0 || g.Timeout <= g.Observe || g.Timeout-g.Observe <= s.Rollout.MinReady {
			return errors.New("rollout.guard requires observe >= 0 and timeout > minReady + observe")
		}
	}
	if s.Stable && s.Rollout != nil && s.Rollout.Surge != nil && *s.Rollout.Surge > 0 {
		return errors.New("rollout: stable instances replace in place, so surge has to be 0")
	}
	return nil
}

func (j *JobSpec) validate() error {
	if m := j.Maintenance; m != nil && m.SupervisorVersion != "" {
		if !ValidVersionLabel(m.SupervisorVersion) || m.DryRun || m.PrimaryService != "" || !reflect.ValueOf(j.Template).IsZero() {
			return errors.New("supervisorVersion requires an exact version and no template, dryRun or primaryService")
		}
	} else if err := j.Template.validate(true); err != nil {
		return err
	}
	if j.Resources.ReservesStorage() && j.Maintenance != nil {
		return errors.New("resources: disk and iops conflict with maintenance")
	}
	if len(j.Placement.Avoid) != 0 && (j.Every || j.Maintenance != nil) {
		return errors.New("placement.avoid conflicts with every or maintenance")
	}
	if j.Every && j.Placement.Affinity != nil {
		return errors.New("placement.affinity conflicts with every: one instance per node")
	}
	if j.Every && len(j.Placement.DomainKeys()) != 0 {
		return errors.New("placement.failureDomain conflicts with every: one instance per node")
	}
	if j.Parallel < 0 || (j.Parallel > 0 && !j.Every) {
		return errors.New("parallel must be nonnegative and requires every")
	}
	if j.RetryCount() < 0 {
		return errors.New("retries can't be negative")
	}
	if j.Backoff < 0 || j.Deadline < 0 {
		return errors.New("backoff and deadline can't be negative")
	}
	if j.Backoff == 0 {
		j.Backoff = Duration(10 * time.Second)
	}
	if j.Maintenance != nil {
		return j.validateMaintenance()
	}
	return nil
}

func (s *ScheduleSpec) validate() error {
	if _, err := ParseCron(s.Cron); err != nil {
		return err
	}
	if s.Zone != "" {
		if _, err := time.LoadLocation(s.Zone); err != nil {
			return fmt.Errorf("zone %q: %v", s.Zone, err)
		}
	}
	if s.Workflow != "" {
		if err := ValidName(s.Workflow, MaxWorkflowName); err != nil {
			return fmt.Errorf("workflow: %w", err)
		}
		if !reflect.ValueOf(s.Job).IsZero() {
			return errors.New("job and workflow: one or the other")
		}
		if s.Concurrency != "" || s.Keep != nil {
			return errors.New("concurrency and keep: the workflow's, not the schedule's")
		}
		return validInputs(s.Inputs)
	}
	if len(s.Inputs) > 0 {
		return errors.New("inputs: only with workflow")
	}
	switch s.Concurrency {
	case "":
		s.Concurrency = "forbid"
	case "forbid", "allow", "replace":
	default:
		return fmt.Errorf("concurrency %q: want forbid, allow or replace", s.Concurrency)
	}
	if s.KeepCount() < 0 {
		return errors.New("keep can't be negative")
	}
	if s.Job.Maintenance != nil && s.Concurrency != "forbid" {
		return errors.New("maintenance requires concurrency forbid")
	}
	if m := s.Job.Maintenance; m != nil && m.SupervisorVersion != "" {
		return errors.New("supervisor upgrades require a standalone Job")
	}
	return s.Job.validate()
}

// zones keeps the time zones read so far: time.LoadLocation reads the
// zone's file every time, and the controllers ask on every pass. Only
// zones that exist are kept, so there are no more than the system has.
var zones sync.Map // name to *time.Location

// Location is the schedule's time zone.
func (s *ScheduleSpec) Location() *time.Location {
	if s.Zone == "" {
		return time.UTC
	}
	if loc, ok := zones.Load(s.Zone); ok {
		return loc.(*time.Location)
	}
	loc, err := time.LoadLocation(s.Zone)
	if err != nil {
		return time.UTC
	}
	zones.Store(s.Zone, loc)
	return loc
}

var healthPath = regexp.MustCompile(`^/[a-zA-Z0-9_./~-]*$`)

func validHealthPath(p string) bool {
	return len(p) <= 1024 && healthPath.MatchString(p) && path.Clean(p) == p
}

func (r *RouteSpec) validate() error {
	r.Host = strings.ToLower(strings.TrimSuffix(r.Host, "."))
	if r.Host == "" || strings.ContainsAny(r.Host, "/: \t?#") {
		return fmt.Errorf("host %q: a host name like web.example.com", r.Host)
	}
	if r.Path == "" {
		r.Path = "/"
	}
	if !strings.HasPrefix(r.Path, "/") || strings.ContainsAny(r.Path, " \t?#") {
		return fmt.Errorf("path %q: starts with /, with no spaces, ? or #", r.Path)
	}
	if err := ValidName(r.Service, maxName(KindService)); err != nil {
		return fmt.Errorf("service: %w", err)
	}
	if h := r.Health; h != nil {
		if r.GRPC {
			return errors.New("route health requires an HTTP backend, not gRPC")
		}
		if !validHealthPath(h.Path) {
			return errors.New("health.path must be a clean absolute path like /ready")
		}
		if h.Every.D() < time.Second || h.Every.D() > 5*time.Minute {
			return errors.New("health.every must be between 1s and 5m")
		}
		if h.Timeout.D() < 100*time.Millisecond || h.Timeout.D() > 30*time.Second || h.Timeout > h.Every {
			return errors.New("health.timeout must be between 100ms and 30s and no longer than every")
		}
	}
	if l := r.Limits; l != nil {
		if l.RequestsPerSecond < 0 || l.Burst < 0 || l.MaxInFlight < 0 || l.BackendTimeout < 0 {
			return errors.New("route limits can't be negative")
		}
		if l.RequestsPerSecond == 0 && l.Burst != 0 {
			return errors.New("burst requires requestsPerSecond")
		}
		if l.FailureThreshold != 0 || l.OpenFor != 0 {
			if l.FailureThreshold < 1 || l.OpenFor <= 0 || l.BackendTimeout <= 0 {
				return errors.New("a circuit breaker needs positive failureThreshold, openFor and backendTimeout")
			}
		}
		if l.RequestsPerSecond == 0 && l.MaxInFlight == 0 && l.BackendTimeout == 0 {
			return errors.New("route limits need requestsPerSecond, maxInFlight or backendTimeout")
		}
	}
	if r.CanaryService != "" || r.CanaryPercent != 0 || r.CanarySteps != nil {
		if r.Port == "" {
			return errors.New("canaryService requires a named port")
		}
		if err := ValidName(r.CanaryService, maxName(KindService)); err != nil {
			return fmt.Errorf("canaryService: %w", err)
		}
		if r.CanaryService == r.Service {
			return errors.New("canaryService must differ from service")
		}
		if r.CanarySteps != nil {
			if r.CanaryPercent != 0 || len(r.CanarySteps) == 0 {
				return errors.New("use nonempty canarySteps instead of canaryPercent")
			}
			last := 0
			for _, step := range r.CanarySteps {
				if step.Weight <= last || step.Weight > 100 {
					return errors.New("canarySteps weights must increase from 1 through 100")
				}
				if step.Weight == 100 && step.Observe != 0 && r.CanaryMetrics == nil {
					return errors.New("observe at 100 requires canaryMetrics")
				}
				if (step.Weight < 100 || step.Observe != 0) && step.Observe.D() < time.Second {
					return errors.New("canarySteps need observe of at least 1s, optional at 100")
				}
				last = step.Weight
			}
			if last != 100 {
				return errors.New("canarySteps must end at 100")
			}
		} else if r.CanaryPercent < 1 || r.CanaryPercent > 99 {
			return errors.New("canaryPercent must be between 1 and 99")
		}
	}
	if m := r.CanaryMetrics; m != nil {
		return m.validate(r)
	}
	return nil
}

// ReadFiles reads YAML from each path; a directory gives its *.yaml and
// *.yml files, sorted, not recursing. "-" is standard input.
func ReadFiles(paths []string) ([]*Object, error) {
	var parser YAMLParser
	var out []*Object
	for _, p := range paths {
		var files []string
		if p == "-" {
			files = []string{"-"}
		} else if st, err := os.Stat(p); err != nil {
			return nil, err
		} else if st.IsDir() {
			ents, err := os.ReadDir(p)
			if err != nil {
				return nil, err
			}
			for _, e := range ents {
				if ext := filepath.Ext(e.Name()); !e.IsDir() && (ext == ".yaml" || ext == ".yml") {
					files = append(files, filepath.Join(p, e.Name()))
				}
			}
			sort.Strings(files)
		} else {
			files = []string{p}
		}
		for _, f := range files {
			var data []byte
			var err error
			if f == "-" {
				data, err = io.ReadAll(os.Stdin)
			} else {
				data, err = os.ReadFile(f)
			}
			if err != nil {
				return nil, err
			}
			objs, err := parser.Parse(data)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", f, err)
			}
			out = append(out, objs...)
		}
	}
	seen := map[string]bool{}
	for _, o := range out {
		if seen[o.Ref()] {
			return nil, fmt.Errorf("%s twice", o.Ref())
		}
		seen[o.Ref()] = true
	}
	return out, nil
}

// SplitCommand splits a command line on spaces, keeping 'single' and
// "double" quoted parts together and taking \ as an escape outside single
// quotes. There's no shell: no globs, pipes or variables.
func SplitCommand(s string) ([]string, error) {
	var out []string
	var cur strings.Builder
	in := false
	var quote rune
	esc := false
	for _, r := range s {
		switch {
		case esc:
			cur.WriteRune(r)
			esc = false
		case r == '\\' && quote != '\'':
			esc = true
			in = true
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				cur.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
			in = true
		case r == ' ' || r == '\t' || r == '\n':
			if in {
				out = append(out, cur.String())
				cur.Reset()
				in = false
			}
		default:
			cur.WriteRune(r)
			in = true
		}
	}
	if quote != 0 || esc {
		return nil, fmt.Errorf("unfinished quote or escape in %q", s)
	}
	if in {
		out = append(out, cur.String())
	}
	return out, nil
}
