package ctrl

import (
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// SupervisorIdle is stricter than pool idleness. Every-node jobs and
// services count, as do lost instances that could resume on this node.
func (v *View) SupervisorIdle(name string) bool {
	n := v.Nodes[name]
	if n == nil || !n.Status.Ready || n.Spec.Drain || v.maintenanceReservations()[name] {
		return false
	}
	return v.noAssignments(name)
}

func (v *View) noAssignments(name string) bool {
	for _, in := range v.Instances {
		if in.Spec.Node == name && (!in.Status.Terminal() || in.Status.Phase == spec.PhaseLost) {
			return false
		}
	}
	return true
}

// nodes marks silent nodes down and what ran on them lost, and drains
// nodes asked to.
func nodes(v *View) {
	for _, name := range sorted(v.Nodes) {
		n := v.Nodes[name]
		if n.Status.RecoveryOnly && v.losses == nil && !v.incomplete {
			v.losses = make(map[string]int)
		}
		if n.Status.Ready && v.Now.Sub(v.Seen[name]) > v.TTL {
			v.ExpiredNodes = append(v.ExpiredNodes, name)
			n.Status.Ready, n.Status.Since, n.Status.Message = false, v.Now, "missed its heartbeats"
			save(v, n)
		}
	}
	v.initBudgets()
	for _, name := range v.instanceNames() {
		in := v.Instances[name]
		if !running(in) {
			continue
		}
		n := v.Nodes[in.Spec.Node]
		if n == nil || !n.Status.Ready {
			if v.losses != nil && live(in) {
				if name, ok := strings.CutPrefix(in.Owner, spec.KindService+"/"); ok && v.recoverable(v.Services[name], in) {
					v.losses[name]++
				}
			}
			in.Status.Phase, in.Status.Ready, in.Status.Finished = spec.PhaseLost, false, v.Now
			in.Status.Message = "node " + in.Spec.Node + " is down"
			if n == nil {
				in.Status.Message = "node " + in.Spec.Node + " is gone"
			}
			// Stable instances wait for their node; the rest are
			// replaced elsewhere.
			if in.Spec.Ordinal == nil && in.Spec.Desired == spec.DesiredRun {
				in.Spec.Desired, in.Spec.Reason = spec.DesiredStop, "node down"
			}
			save(v, in)
			continue
		}
		if n.Spec.Drain && in.Spec.Desired == spec.DesiredRun && strings.HasPrefix(in.Owner, spec.KindService+"/") {
			v.disrupt(in, "node draining")
		}
	}
}

// gc stops instances whose owner is gone and deletes what's finished
// and no longer needed: those instances, finished instances of services
// after GCAge, jobs of deleted schedules and runs, runs of deleted
// workflows, and nodes down for NodeGC.
func gc(v *View) {
	for _, name := range v.instanceNames() {
		in := v.Instances[name]
		if !v.exists(in.Owner) {
			if running(in) {
				v.stop(in, "owner deleted")
			} else {
				remove(v, in, v.Instances)
			}
			continue
		}
		if running(in) || in.Spec.Ordinal != nil {
			continue
		}
		if strings.HasPrefix(in.Owner, spec.KindService+"/") && !in.Status.Finished.IsZero() && v.Now.Sub(in.Status.Finished) > v.GCAge {
			remove(v, in, v.Instances)
		}
	}
	for _, name := range sorted(v.Jobs) {
		if j := v.Jobs[name]; j.Owner != "" && !v.exists(j.Owner) {
			remove(v, j, v.Jobs)
		}
	}
	for _, name := range sorted(v.Runs) {
		if r := v.Runs[name]; !v.exists(r.Owner) {
			remove(v, r, v.Runs)
		}
	}
	for _, name := range sorted(v.Nodes) {
		n := v.Nodes[name]
		if !n.Status.Ready && !n.Status.Since.IsZero() && v.Now.Sub(n.Status.Since) > v.NodeGC {
			remove(v, n, v.Nodes)
		}
	}
}

func (v *View) exists(ref string) bool {
	kind, name, _ := strings.Cut(ref, "/")
	switch kind {
	case spec.KindService:
		return v.Services[name] != nil
	case spec.KindJob:
		return v.Jobs[name] != nil
	case spec.KindSchedule:
		return v.Schedules[name] != nil
	case spec.KindWorkflow:
		return v.Workflows[name] != nil
	case spec.KindRun:
		return v.Runs[name] != nil
	}
	return false
}
