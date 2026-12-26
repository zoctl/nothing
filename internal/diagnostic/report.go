// Package diagnostic builds read-only reports shared by the CLI and web console.
package diagnostic

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

func List[S, T any](ctx context.Context, c *api.Client, kind string) (map[string]*spec.Typed[S, T], error) {
	var list []*spec.Typed[S, T]
	if _, err := c.Get(ctx, "/v1/objects/"+kind, &list); err != nil {
		return nil, err
	}
	if list == nil {
		return nil, fmt.Errorf("missing %s list", kind)
	}
	byName := make(map[string]*spec.Typed[S, T], len(list))
	for _, obj := range list {
		if obj == nil || obj.Kind != kind || obj.Name == "" || byName[obj.Name] != nil {
			return nil, fmt.Errorf("invalid %s list", kind)
		}
		byName[obj.Name] = obj
	}
	return byName, nil
}

// Keep the HTTP status (including main's 401 hint), not the response
// body or a transport error containing a URL.
func ReadError(cmd, what string, err error) error {
	msg := cmd + ": could not read " + what
	var ae *api.Error
	if errors.As(err, &ae) {
		return &api.Error{Status: ae.Status, Message: msg}
	}
	return errors.New(msg)
}

func EligibleNodes(s *spec.Service, nodes map[string]*spec.Node) int {
	count := 0
	for _, n := range nodes {
		if n.Status.Ready && !n.Spec.Drain && !n.Spec.Unschedulable && n.Status.WorkspaceRun == "" && !n.Status.RecoveryOnly && s.Spec.Placement.Nodes.Matches(ctrl.NodeLabels(n)) {
			count++
		}
	}
	return count
}

// Match the scheduler messages counted by nothing_unplaced.
func Unplaced(msg string) bool {
	return strings.HasPrefix(msg, "no node fits") || strings.HasPrefix(msg, "no nodes")
}

// Valid keeps kind and name out of requests that don't take an object.
func Valid(cmd, kind, name string) bool {
	switch cmd {
	case "capacity", "why-pending":
		return kind == "" && name == ""
	case "explain":
		return (kind == spec.KindService || kind == spec.KindJob || kind == spec.KindInstance) && spec.ValidName(name, 63) == nil
	case "dependencies":
		return kind == spec.KindService && spec.ValidName(name, 63) == nil
	case "rotation":
		return kind == spec.KindSecret && spec.ValidName(name, 63) == nil
	}
	return false
}

// Read returns []ctrl.NodeCapacity, []Wait, Placement, Dependencies or Rotation.
// No partial results: missing claims could make a full node appear to fit.
func Read(ctx context.Context, c *api.Client, cmd, kind, name string) (any, error) {
	if !Valid(cmd, kind, name) {
		return nil, errors.New("invalid diagnostic request")
	}
	var st struct {
		CaughtUp bool `json:"caught_up"`
	}
	if _, err := c.Get(ctx, "/v1/status", &st); err != nil {
		return nil, ReadError(cmd, "Raft status", err)
	}
	if !st.CaughtUp {
		return nil, errors.New("server has not caught up")
	}
	if cmd == "rotation" {
		return rotation(ctx, c, name)
	}
	var v ctrl.View
	var err error
	if kind == spec.KindService || cmd == "why-pending" {
		v.Services, err = List[spec.ServiceSpec, spec.ServiceStatus](ctx, c, spec.KindService)
		if err != nil {
			return nil, ReadError(cmd, "services", err)
		}
	}
	if cmd == "dependencies" {
		if v.Services[name] == nil {
			return nil, errors.New("service not found")
		}
		routes, err := List[spec.RouteSpec, spec.RouteStatus](ctx, c, spec.KindRoute)
		if err != nil {
			return nil, ReadError(cmd, "routes", err)
		}
		return dependencies(v.Services[name], routes), nil
	}
	v.Nodes, err = List[spec.NodeSpec, spec.NodeStatus](ctx, c, spec.KindNode)
	if err != nil {
		return nil, ReadError(cmd, "nodes", err)
	}
	if kind == spec.KindJob || kind == "" {
		v.Jobs, err = List[spec.JobSpec, spec.JobStatus](ctx, c, spec.KindJob)
		if err != nil {
			return nil, ReadError(cmd, "jobs", err)
		}
	}
	v.Instances, err = List[spec.InstanceSpec, spec.InstanceStatus](ctx, c, spec.KindInstance)
	if err != nil {
		return nil, ReadError(cmd, "instances", err)
	}
	v.Now = time.Now()
	switch cmd {
	case "capacity":
		return v.Capacity(), nil
	case "why-pending":
		return pending(&v), nil
	default:
		return explain(&v, kind, name)
	}
}

// Only report facts from fields with known meanings. In particular never
// copy a status message: it can include the output of a failed command.
type Wait struct {
	Object string `json:"object"`
	Detail string `json:"detail"`
}

// jobOnce leaves the phase running during backoff. Match only its retry
// notice, never report the failed command's output inside the parentheses.
func runningRetry(j *spec.Job) bool {
	st := &j.Status
	return !j.Spec.Every && st.Phase == spec.JobRunning && st.Attempts > 0 &&
		strings.HasPrefix(st.Message, fmt.Sprintf("try %d failed (", st.Attempts))
}

func pending(v *ctrl.View) []Wait {
	rows := []Wait{}
	for _, s := range v.Services {
		if s.Status.Generation != s.Generation {
			rows = append(rows, Wait{s.Ref(), "waiting for controller status"})
			continue
		}
		if Unplaced(s.Status.Message) {
			rows = append(rows, Wait{s.Ref(), "no node fits; see nothing explain service " + s.Name})
		} else if s.Spec.Every && s.Status.Message != "" && s.Status.Replicas < EligibleNodes(s, v.Nodes) {
			rows = append(rows, Wait{s.Ref(), "missing per-node copy; see nothing explain service " + s.Name})
		}
	}
	// The Job can still have an old placement or retry message. jobOnce
	// won't place a new try while one is unfinished or after a success.
	covered := map[string]bool{}
	for _, in := range v.Instances {
		name, ok := strings.CutPrefix(in.Owner, spec.KindJob+"/")
		if !ok || (in.Status.Terminal() && in.Status.Phase != spec.PhaseSucceeded) {
			continue
		}
		if j := v.Jobs[name]; j != nil && j.Generation == in.Spec.Generation {
			covered[name] = true
		}
	}
	for _, j := range v.Jobs {
		if j.Spec.Cancel {
			continue
		}
		var why string
		switch {
		case j.Status.Generation != j.Generation:
			why = "waiting for controller status"
		case j.Status.Done() || (!j.Spec.Every && covered[j.Name]):
			continue
		case j.Spec.Maintenance != nil:
			if j.Status.Phase == spec.JobPending {
				why = "waiting on maintenance checks"
			}
		case Unplaced(j.Status.Message):
			why = "no node fits; see nothing explain job " + j.Name
		case runningRetry(j):
			why = "awaiting retry; see nothing explain job " + j.Name
		case j.Spec.Every && j.Status.Phase == spec.JobRunning && j.Status.Attempts == 0:
			why = "awaiting per-node assignment; see nothing explain job " + j.Name
		case j.Status.Phase == spec.JobPending:
			why = "awaiting assignment or retry; see nothing explain job " + j.Name
		}
		if why != "" {
			rows = append(rows, Wait{j.Ref(), why})
		}
	}
	for _, in := range v.Instances {
		if in.Spec.Ordinal != nil && in.Status.Terminal() {
			kind, name, ok := strings.Cut(in.Owner, "/")
			s := v.Services[name]
			if ok && kind == spec.KindService && s != nil && s.Spec.Stable && *in.Spec.Ordinal < s.Spec.ReplicaCount() {
				rows = append(rows, Wait{in.Ref(), assignment(v, in) + "; waiting for in-place restart"})
			}
			continue
		}
		if in.Spec.Desired == spec.DesiredRun && (in.Status.Phase == "" || in.Status.Phase == spec.PhasePending) {
			rows = append(rows, Wait{in.Ref(), assignment(v, in)})
		}
	}
	slices.SortFunc(rows, func(a, b Wait) int { return strings.Compare(a.Object, b.Object) })
	return rows
}

func assignment(v *ctrl.View, in *spec.Instance) string {
	node := in.Spec.Node
	state := "assigned to " + node
	if in.Spec.Ordinal != nil {
		state = "pinned to " + node
	}
	switch n := v.Nodes[node]; {
	case n == nil:
		state += " (node missing)"
	case !n.Status.Ready:
		state += " (node not ready)"
	case n.Spec.Drain:
		state += " (draining)"
	}
	switch {
	case in.Status.Terminal():
		return state + "; " + in.Status.Phase
	case in.Spec.Desired == spec.DesiredStop:
		return state + "; stop requested"
	case in.Status.Phase == "":
		return state + "; no agent status yet"
	case in.Status.Phase == spec.PhasePending:
		return state + "; waiting for startup"
	case in.Status.Ready:
		return state + "; reported ready"
	default:
		return state + "; not ready"
	}
}

type Placement struct {
	Object string         `json:"object"`
	Detail string         `json:"detail"`
	Nodes  []ctrl.NodeFit `json:"nodes,omitempty"`
	Roles  []RoleCount    `json:"roles,omitempty"`
}

func explain(v *ctrl.View, kind, name string) (Placement, error) {
	r := Placement{Object: kind + "/" + name}
	var t *spec.Template
	var every bool
	switch kind {
	case spec.KindInstance:
		in := v.Instances[name]
		if in == nil {
			return Placement{}, errors.New("instance not found")
		}
		r.Detail = fmt.Sprintf("%s; owner %s generation %d; restarts %d", assignment(v, in), in.Owner, in.Spec.Generation, in.Status.Restarts)
	case spec.KindService:
		s := v.Services[name]
		if s == nil {
			return Placement{}, errors.New("service not found")
		}
		r.Roles = RoleCounts(s, v.Nodes, v.Instances)
		t, every = &s.Spec.Template, s.Spec.Every
		r.Detail = "one additional replica"
		if s.Spec.Stable {
			r.Detail = "one new ordinal; existing ordinals stay pinned"
		}
	case spec.KindJob:
		j := v.Jobs[name]
		if j == nil {
			return Placement{}, errors.New("job not found")
		}
		if j.Spec.Maintenance != nil {
			r.Detail = "maintenance uses its own inventory and safety checks"
			break
		}
		t, every = &j.Spec.Template, j.Spec.Every
		r.Detail = "one additional try, ignoring retry timing"
	}
	if t != nil {
		if every {
			r.Detail = "per-node fit, ignoring rollout and retry progress"
		}
		r.Nodes = v.ExplainPlacement(r.Object, t, every)
		if kind == spec.KindService {
			switch class := v.Services[name].Spec.PriorityClass; class {
			case "high", "normal", "low":
				r.Detail += "; priority class " + class
			}
		}
		if len(r.Nodes) == 0 {
			r.Detail += "; no nodes"
		}
	}
	return r, nil
}

type Dependencies struct {
	Object  string   `json:"object"`
	Inputs  []string `json:"inputs"`
	Primary []string `json:"primaryFor"`
	Canary  []string `json:"canaryFor"`
}

// ServiceInputs uses the agent's reference parser. Never fetch the sources:
// neither template values nor the keys in the references belong here.
func ServiceInputs(s *spec.Service) []string {
	inputs := []string{}
	for _, ref := range s.Spec.Template.Refs() {
		kind, name, _, ok := spec.SourceOf(ref)
		if ok && spec.ValidName(name, 63) == nil {
			inputs = append(inputs, kind+"/"+name)
		}
	}
	for _, m := range s.Spec.Volumes {
		inputs = append(inputs, "Volume/"+m.Volume)
	}
	slices.Sort(inputs)
	return slices.Compact(inputs)
}

func dependencies(s *spec.Service, routes map[string]*spec.Route) Dependencies {
	report := Dependencies{s.Ref(), ServiceInputs(s), []string{}, []string{}}
	for _, route := range routes {
		if route.Spec.Service == s.Name {
			report.Primary = append(report.Primary, route.Ref())
		}
		if route.Spec.CanaryService == s.Name {
			report.Canary = append(report.Canary, route.Ref())
		}
	}
	slices.Sort(report.Primary)
	slices.Sort(report.Canary)
	return report
}
