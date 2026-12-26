package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

func diagnose(ctx context.Context, out io.Writer, c *api.Client, cmd string, args []string) error {
	var kind, name string
	if cmd == "explain" || cmd == "dependencies" {
		if len(args) >= 2 {
			kind, _ = spec.KnownKind(args[0])
			name = args[1]
			args = args[2:]
		}
		if cmd == "dependencies" && (kind != spec.KindService || spec.ValidName(name, 63) != nil) {
			return errors.New("usage: nothing dependencies service NAME [-o json]")
		}
		if (kind != spec.KindService && kind != spec.KindJob && kind != spec.KindInstance) || spec.ValidName(name, 63) != nil {
			return errors.New("usage: nothing explain service|job|instance NAME [-o json]")
		}
	}
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	format := fs.String("o", "", "")
	if fs.Parse(args) != nil || fs.NArg() != 0 || (*format != "" && *format != "json") {
		return errors.New(cmd + ": expected only [-o json] after arguments")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var st struct {
		CaughtUp bool `json:"caught_up"`
	}
	if _, err := c.Get(ctx, "/v1/status", &st); err != nil {
		return diagnosticReadError(cmd, "Raft status", err)
	}
	if !st.CaughtUp {
		return errors.New("server has not caught up")
	}
	var v ctrl.View
	var err error
	if kind == spec.KindService || cmd == "why-pending" {
		v.Services, err = resilienceList[spec.ServiceSpec, spec.ServiceStatus](ctx, c, spec.KindService)
		if err != nil {
			return diagnosticReadError(cmd, "services", err)
		}
	}
	if cmd == "dependencies" {
		if v.Services[name] == nil {
			return errors.New("service not found")
		}
		routes, err := resilienceList[spec.RouteSpec, spec.RouteStatus](ctx, c, spec.KindRoute)
		if err != nil {
			return diagnosticReadError(cmd, "routes", err)
		}
		return showDependencies(out, *format, v.Services[name], routes)
	}
	v.Nodes, err = resilienceList[spec.NodeSpec, spec.NodeStatus](ctx, c, spec.KindNode)
	if err != nil {
		return diagnosticReadError(cmd, "nodes", err)
	}
	if kind == spec.KindJob || kind == "" {
		v.Jobs, err = resilienceList[spec.JobSpec, spec.JobStatus](ctx, c, spec.KindJob)
		if err != nil {
			return diagnosticReadError(cmd, "jobs", err)
		}
	}
	v.Instances, err = resilienceList[spec.InstanceSpec, spec.InstanceStatus](ctx, c, spec.KindInstance)
	if err != nil {
		return diagnosticReadError(cmd, "instances", err)
	}
	v.Now = time.Now()
	switch cmd {
	case "capacity":
		return showCapacity(out, *format, v.Capacity())
	case "why-pending":
		return showPending(out, *format, &v)
	default:
		return explain(out, *format, &v, kind, name)
	}
}

func showCapacity(out io.Writer, format string, rows []ctrl.NodeCapacity) error {
	if format == "json" {
		return printJSON(out, rows)
	}
	total := func(n int) string {
		if n <= 0 {
			return "?"
		}
		return strconv.Itoa(n)
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NODE\tSTATE\tCPU(m) HELD/TOTAL\tMiB HELD/TOTAL\tFREE PORTS\tMAINTENANCE")
	for _, r := range rows {
		fmt.Fprintf(w, "%s\t%s\t%d/%s\t%d/%s\t%d\t%t\n", r.Node, r.State, r.ReservedCPU, total(r.CPU), r.ReservedMemory, total(r.Memory), r.FreePorts, r.Maintenance)
	}
	return w.Flush()
}

// Only report facts from fields with known meanings. In particular never
// copy a status message: it can include the output of a failed command.
type waitReason struct {
	Object string `json:"object"`
	Detail string `json:"detail"`
}

func showPending(out io.Writer, format string, v *ctrl.View) error {
	rows := []waitReason{}
	for _, s := range v.Services {
		if s.Status.Generation != s.Generation {
			rows = append(rows, waitReason{s.Ref(), "waiting for controller status"})
			continue
		}
		if doctorUnplaced(s.Status.Message) {
			rows = append(rows, waitReason{s.Ref(), "no node fits; see nothing explain service " + s.Name})
		} else if s.Spec.Every && s.Status.Message != "" && s.Status.Replicas < eligibleNodes(s, v.Nodes) {
			rows = append(rows, waitReason{s.Ref(), "missing per-node copy; see nothing explain service " + s.Name})
		}
	}
	// A try can still have the old placement message until the agent
	// reports it running. Show its startup wait instead of a second wait.
	assigned := map[string]bool{}
	for _, in := range v.Instances {
		name, ok := strings.CutPrefix(in.Owner, spec.KindJob+"/")
		if !ok || in.Status.Terminal() || in.Spec.Desired != spec.DesiredRun {
			continue
		}
		if j := v.Jobs[name]; j != nil && j.Generation == in.Spec.Generation {
			assigned[name] = true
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
		case j.Status.Done() || (!j.Spec.Every && assigned[j.Name]):
			continue
		case j.Spec.Maintenance != nil:
			if j.Status.Phase == spec.JobPending {
				why = "waiting on maintenance checks"
			}
		case doctorUnplaced(j.Status.Message):
			why = "no node fits; see nothing explain job " + j.Name
		case j.Spec.Every && j.Status.Phase == spec.JobRunning && j.Status.Attempts == 0:
			why = "awaiting per-node assignment; see nothing explain job " + j.Name
		case j.Status.Phase == spec.JobPending:
			why = "awaiting assignment or retry; see nothing explain job " + j.Name
		}
		if why != "" {
			rows = append(rows, waitReason{j.Ref(), why})
		}
	}
	for _, in := range v.Instances {
		if in.Spec.Ordinal != nil && in.Status.Terminal() {
			kind, name, ok := strings.Cut(in.Owner, "/")
			s := v.Services[name]
			if ok && kind == spec.KindService && s != nil && s.Spec.Stable && *in.Spec.Ordinal < s.Spec.ReplicaCount() {
				rows = append(rows, waitReason{in.Ref(), assignment(v, in) + "; waiting for in-place restart"})
			}
			continue
		}
		if in.Spec.Desired == spec.DesiredRun && (in.Status.Phase == "" || in.Status.Phase == spec.PhasePending) {
			rows = append(rows, waitReason{in.Ref(), assignment(v, in)})
		}
	}
	slices.SortFunc(rows, func(a, b waitReason) int { return strings.Compare(a.Object, b.Object) })
	if format == "json" {
		return printJSON(out, rows)
	}
	if len(rows) == 0 {
		_, err := fmt.Fprintln(out, "no pending work reported")
		return err
	}
	for _, r := range rows {
		if _, err := fmt.Fprintf(out, "%s: %s\n", r.Object, r.Detail); err != nil {
			return err
		}
	}
	return nil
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

type placementReport struct {
	Object string         `json:"object"`
	Detail string         `json:"detail"`
	Nodes  []ctrl.NodeFit `json:"nodes,omitempty"`
}

func explain(out io.Writer, format string, v *ctrl.View, kind, name string) error {
	r := placementReport{Object: kind + "/" + name}
	var t *spec.Template
	var every bool
	switch kind {
	case spec.KindInstance:
		in := v.Instances[name]
		if in == nil {
			return errors.New("instance not found")
		}
		r.Detail = fmt.Sprintf("%s; owner %s generation %d; restarts %d", assignment(v, in), in.Owner, in.Spec.Generation, in.Status.Restarts)
	case spec.KindService:
		s := v.Services[name]
		if s == nil {
			return errors.New("service not found")
		}
		t, every = &s.Spec.Template, s.Spec.Every
		r.Detail = "one additional replica"
		if s.Spec.Stable {
			r.Detail = "one new ordinal; existing ordinals stay pinned"
		}
	case spec.KindJob:
		j := v.Jobs[name]
		if j == nil {
			return errors.New("job not found")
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
		if len(r.Nodes) == 0 {
			r.Detail += "; no nodes"
		}
	}
	if format == "json" {
		return printJSON(out, r)
	}
	var text strings.Builder
	fmt.Fprintf(&text, "%s: %s\n", r.Object, r.Detail)
	for _, f := range r.Nodes {
		detail := "fits"
		switch {
		case f.Assigned:
			detail = "already assigned"
		case f.Rejected != "":
			detail = diagnosticText(f.Rejected)
			if f.Hint != "" {
				detail += "; " + f.Hint
			}
		case f.Rank > 0:
			detail = fmt.Sprintf("fits, rank %d", f.Rank)
		}
		fmt.Fprintf(&text, "  %s: %s\n", f.Node, detail)
	}
	_, err := io.WriteString(out, text.String())
	return err
}

func diagnosticText(s string) string {
	q := strconv.Quote(s)
	return q[1 : len(q)-1]
}

// Use the same reference parser as the agent. Never fetch the sources:
// neither template values nor the keys in the references belong here.
func showDependencies(out io.Writer, format string, s *spec.Service, routes map[string]*spec.Route) error {
	report := struct {
		Object  string   `json:"object"`
		Inputs  []string `json:"inputs"`
		Primary []string `json:"primaryFor"`
		Canary  []string `json:"canaryFor"`
	}{s.Ref(), []string{}, []string{}, []string{}}
	for _, ref := range s.Spec.Template.Refs() {
		kind, name, _, ok := spec.SourceOf(ref)
		if ok && spec.ValidName(name, 63) == nil {
			report.Inputs = append(report.Inputs, kind+"/"+name)
		}
	}
	for _, m := range s.Spec.Volumes {
		report.Inputs = append(report.Inputs, "Volume/"+m.Volume)
	}
	for _, route := range routes {
		if route.Spec.Service == s.Name {
			report.Primary = append(report.Primary, route.Ref())
		}
		if route.Spec.CanaryService == s.Name {
			report.Canary = append(report.Canary, route.Ref())
		}
	}
	slices.Sort(report.Inputs)
	report.Inputs = slices.Compact(report.Inputs)
	slices.Sort(report.Primary)
	slices.Sort(report.Canary)
	if format == "json" {
		return printJSON(out, report)
	}
	list := func(refs []string) string {
		if len(refs) == 0 {
			return "-"
		}
		for i, ref := range refs {
			refs[i] = diagnosticText(ref)
		}
		return strings.Join(refs, ", ")
	}
	_, err := fmt.Fprintf(out, "%s\n  inputs: %s\n  primary for: %s\n  canary for: %s\n", report.Object, list(report.Inputs), list(report.Primary), list(report.Canary))
	return err
}
