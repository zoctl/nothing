package ctrl

import (
	"errors"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Preemption contains only the proposed disruption, never a workload spec.
type Preemption struct {
	Service      string `json:"service"`
	Instance     string `json:"instance"`
	UID          uint64 `json:"uid"`
	Node         string `json:"node"`
	Owner        string `json:"owner"`
	Remaining    int    `json:"remaining"`
	MinAvailable int    `json:"minAvailable"`
}

// PlanPreemption proposes one ordinary stop. The node keeps its claims
// until it reports the stop; only a later pass may use the freed room.
func (v *View) PlanPreemption(service, instance string) (Preemption, []store.Op, error) {
	var plan Preemption
	high, victim := v.Services[service], v.Instances[instance]
	if high == nil || high.Spec.PriorityClass != "high" || !unplaced(high.Status.Message) || high.Status.Replicas >= high.Spec.ReplicaCount() {
		return plan, nil, errors.New("need a high priority Service waiting for a replica")
	}
	if pendingRecovery(high) > 0 {
		return plan, nil, errors.New("waiting for node loss recovery")
	}
	if victim == nil || !live(victim) || victim.UID == 0 || !strings.HasPrefix(victim.Owner, "Service/") {
		return plan, nil, errors.New("need a live Service instance")
	}
	low := v.Services[strings.TrimPrefix(victim.Owner, "Service/")]
	if low == nil || !low.Spec.Preemptible || low.Spec.PriorityClass != "low" || low.Spec.MinAvailable < 1 ||
		!spec.RolloutReady(low) || low.Status.Ready <= low.Spec.MinAvailable || len(low.Spec.Roles) != 0 || len(low.Spec.Volumes) != 0 {
		return plan, nil, errors.New("need a settled preemptible Service above its floor")
	}
	if maintenanceOwner(v, sorted(v.Jobs)) != "" || len(v.maintenanceReservations()) != 0 || len(v.maintenanceRisks()) != 0 {
		return plan, nil, errors.New("maintenance in progress")
	}
	// A stale offer could hide a free slot or let another Service claim it.
	v.PlacementNodes = make(map[string]uint64)
	for name, n := range v.Nodes {
		if !schedulable(n) {
			continue
		}
		if why := v.workerBlock(n); why != "" {
			return plan, nil, errors.New(name + ": " + why)
		}
		if !v.Seen[name].After(v.LeaderSince) || v.Now.Sub(v.Seen[name]) >= v.TTL {
			return plan, nil, errors.New("waiting for fresh placement heartbeats")
		}
		v.PlacementNodes[name] = n.Version
	}
	for _, in := range v.Instances {
		if running(in) && in.Spec.Desired == spec.DesiredStop && strings.HasPrefix(in.Owner, "Service/") {
			return plan, nil, errors.New("waiting for Service stops to finish")
		}
	}
	for _, r := range v.Routes {
		if r.Spec.CanaryService != "" && (r.Spec.Service == low.Name || r.Spec.Service == high.Name ||
			r.Spec.CanaryService == low.Name || r.Spec.CanaryService == high.Name) {
			return plan, nil, errors.New("Service participates in a canary")
		}
	}
	for _, svc := range []*spec.Service{high, low} {
		if svc.Spec.Every || svc.Spec.Stable || svc.Spec.Offline || !svc.PreviewUntil.IsZero() || svc.GitHold ||
			svc.Status.Moving != "" || svc.Spec.Rollout != nil && svc.Spec.Rollout.Guard != nil ||
			svc.Status.Guard != (spec.GuardStatus{}) || svc.Status.Generation != svc.Generation {
			return plan, nil, errors.New("need unguarded fixed replicas at the current generation")
		}
		_, _, minReady := svc.Spec.RolloutPolicy()
		count := 0
		for _, in := range v.owned(svc.Ref()) {
			if !running(in) {
				continue
			}
			count++
			n := v.Nodes[in.Spec.Node]
			if n == nil || !schedulable(n) || n.Status.Version == "supervisor-only" ||
				in.UID < svc.UID || in.Spec.Ordinal != nil || in.Spec.PreviewUID != 0 || !sameTemplate(in, svc) ||
				in.Status.Phase != spec.PhaseRunning || !v.ready(in, minReady) || len(in.Status.Roles) != 0 {
				return plan, nil, errors.New("need current ready replicas on fresh schedulable nodes")
			}
			for _, pool := range v.Pools {
				if spec.Selector(pool.Spec.Labels).Matches(NodeLabels(n)) {
					return plan, nil, errors.New("replica on a Pool node")
				}
			}
		}
		if count != svc.Status.Replicas || count != svc.Status.Updated || count != svc.Status.Ready {
			return plan, nil, errors.New("replica counts changed")
		}
	}
	if node, _, _ := v.place(high.Ref(), &high.Spec.Template); node != "" || !v.wouldClaim(high, victim) {
		return plan, nil, errors.New("stop would not unlock the waiting placement")
	}
	// Decrement the owner's ready count atomically with the stop. A
	// controller stop based on its previous version must be retried.
	stop, owner := *victim, *low
	stop.Spec.Desired, stop.Spec.Reason = spec.DesiredStop, "preempted for "+high.Ref()
	owner.Status.Replicas--
	owner.Status.Ready--
	owner.Status.Updated--
	op := store.Put(&spec.Object{Meta: stop.Meta, Spec: stop.SpecJSON()}).IfVersion(victim.Version)
	op.UID = victim.UID
	status := store.Status(owner.Kind, owner.Name, owner.StatusJSON()).IfVersion(owner.Version)
	status.UID = owner.UID
	plan = Preemption{Service: service, Instance: instance, UID: victim.UID, Owner: low.Name,
		Node: victim.Spec.Node, Remaining: owner.Status.Ready, MinAvailable: low.Spec.MinAvailable}
	return plan, []store.Op{op, status}, nil
}

// Run the high-priority prefix with the stop completed. A simple fits
// check would miss earlier Services claiming the same slot.
func (v *View) wouldClaim(high *spec.Service, victim *spec.Instance) bool {
	sim := View{Now: v.Now, TTL: v.TTL, Seen: v.Seen, LeaderSince: v.LeaderSince, Nodes: v.Nodes, WorkerGrants: v.WorkerGrants}
	sim.defaults()
	for name, s := range v.Services {
		if s.Spec.PriorityClass == "high" && name <= high.Name {
			copy := *s
			sim.Services[name] = &copy
		}
	}
	// An earlier Service might stop an instance in the simulated pass.
	for name, in := range v.Instances {
		if name == victim.Name {
			continue
		}
		if running(in) && v.Nodes[in.Spec.Node] == nil {
			return false
		}
		copy := *in
		sim.Instances[name] = &copy
	}
	sim.w.at = map[string]int{}
	sim.initBudgets()
	services(&sim)
	for _, in := range sim.owned(high.Ref()) {
		if in.UID == 0 && live(in) && in.Spec.Node == victim.Spec.Node {
			return true
		}
	}
	return false
}
