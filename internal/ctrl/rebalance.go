package ctrl

import (
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Only start on a quiet pass. A surge already in flight can finish on a
// busy pass so an unrelated stream of jobs doesn't strand the extra copy.
func (v *View) rebalanceResources(candidates []*spec.Service) {
	if v.balance().moving || v.maintenanceActive() {
		return
	}
	for _, s := range v.Services {
		if unplaced(s.Status.Message) {
			return
		}
	}
	for _, j := range v.Jobs {
		if !j.Status.Done() && unplaced(j.Status.Message) {
			return
		}
	}
	for _, s := range candidates {
		if !v.canMove(s) {
			continue
		}
		copies := v.moveCopies(s, nil)
		if len(copies) == 0 {
			continue
		}
		from, to := v.resourcePair(s, copies, nil)
		if from == nil {
			continue
		}
		before := s.Status
		t := &s.Spec.Template
		in := v.newInstance(spec.KindService, s.Name, s.Generation, s.Labels, t, to, v.ports(to, t), "")
		save(v, in)
		s.Status.MovingFrom, s.Status.Moving, s.Status.Moved = from.Name, in.Name, v.Now
		v.pinMove(copies, to)
		v.serviceStatus(s, before, "")
		return
	}
}

func (v *View) canMove(s *spec.Service) bool {
	g := s.Status.Guard
	if s.GitHold || !s.PreviewUntil.IsZero() || g.UID != 0 && g.Result != "ready" || s.Spec.Resources == nil {
		return false
	}
	for _, r := range v.Routes {
		if r.Spec.CanaryService != "" && (r.Spec.Service == s.Name || r.Spec.CanaryService == s.Name) {
			return false
		}
	}
	return true
}

func (v *View) maintenanceActive() bool {
	return maintenanceOwner(v, sorted(v.Jobs)) != "" || len(v.maintenanceReservations()) != 0
}

func (v *View) moveHeartbeat(n *spec.Node) bool {
	return n != nil && n.Status.Ready && n.Status.Version != "supervisor-only" &&
		v.Seen[n.Name].After(v.LeaderSince) && v.Now.Sub(v.Seen[n.Name]) < v.TTL
}

// The original replica set has to stand on its own, even when the
// decision is to abandon a surge. Never count election grace as readiness.
func (v *View) moveCopies(s *spec.Service, extra *spec.Instance) map[string][]*spec.Instance {
	_, _, minReady := s.Spec.RolloutPolicy()
	copies := map[string][]*spec.Instance{}
	count := 0
	for _, in := range v.owned(s.Ref()) {
		if in == extra || !running(in) {
			continue
		}
		n := v.Nodes[in.Spec.Node]
		if !v.moveHeartbeat(n) || v.workerBlock(n) != "" || in.UID < s.UID || !v.current(in, s) ||
			in.Status.Phase != spec.PhaseRunning || !v.ready(in, minReady) {
			return nil
		}
		copies[n.Name] = append(copies[n.Name], in)
		count++
	}
	if count != s.Spec.ReplicaCount() {
		return nil
	}
	return copies
}

// Compare the two nodes before and after, not just the destination.
// Removing a small reservation from a busy node may barely help it.
func moveGain(from, to *spec.Node, src, dst *held, r *spec.Resources) float64 {
	before, known := src.peak(from, r, 0)
	next, fits := dst.peak(to, r, 1)
	if !known || !fits {
		return 0
	}
	left, _ := src.peak(from, r, -1)
	return 100 * (before - max(left, next))
}

// With an extra copy, recheck only the recorded pair, excluding the
// extra's own ports and reservations from the destination fit check.
func (v *View) resourcePair(s *spec.Service, copies map[string][]*spec.Instance, extra *spec.Instance) (*spec.Instance, string) {
	t := &s.Spec.Template
	allowed := v.movePreference(&t.Placement)
	var on map[string]*held
	var sources, targets []string
	if extra == nil {
		on = v.balance().on
		sources, targets = sorted(copies), sorted(v.Nodes)
	} else {
		from, to := v.Instances[s.Status.MovingFrom].Spec.Node, extra.Spec.Node
		on = map[string]*held{from: v.usage(from), to: v.usageExcept(to, extra)}
		sources, targets = []string{from}, []string{to}
	}
	var best *spec.Instance
	var target string
	var gain float64
	for _, to := range targets {
		n := v.Nodes[to]
		if v.TenantWorkers[to] != v.TenantOwners[s.Ref()] || !v.moveHeartbeat(n) || v.Now.Sub(n.Status.Since) < moveSettle || len(copies[to]) > 0 && t.Placement.Spread == "node" {
			continue
		}
		dst := on[to]
		if dst == nil {
			dst = &held{}
		}
		if v.fitsBeside(n, t, func() *held { return dst }) != "" {
			continue
		}
		for _, from := range sources {
			if len(copies[from]) <= len(copies[to]) || !schedulable(v.Nodes[from]) || !allowed(from, to) {
				continue
			}
			// Check both when starting the surge and before retiring the
			// original. fitsBeside requires a clear destination in both passes.
			src := v.Nodes[from]
			if key := s.Spec.Rebalance.WhenHigh; key != "" && src.Status.Pressure[key] != "high" {
				continue
			}
			g := moveGain(src, n, on[from], dst, t.Resources)
			// Allow for roundoff at an exact percentage-point boundary.
			if g+1e-10 >= float64(s.Spec.Rebalance.MinGain) && g > gain {
				best, target, gain = copies[from][0], to, g
			}
		}
	}
	return best, target
}

func (v *View) pinMove(copies map[string][]*spec.Instance, to string) {
	v.Atomic, v.CheckPlacementIndex = true, true
	for name := range copies {
		v.pinNode(name)
	}
	if to != "" {
		v.pinNode(to)
	}
}

func (v *View) finishResourceMove(s *spec.Service, minReady time.Duration) {
	extra := v.Instances[s.Status.Moving]
	if v.incomplete || !v.moveHeartbeat(v.Nodes[extra.Spec.Node]) {
		return
	}
	copies := v.moveCopies(s, extra)
	if len(copies) == 0 {
		return
	}
	stop, reason, to := extra, "rebalance cancelled", ""
	if v.canMove(s) && !v.maintenanceActive() {
		if from, node := v.resourcePair(s, copies, extra); from != nil {
			if extra.Status.Phase == spec.PhaseRunning && v.ready(extra, minReady) {
				stop, reason, to = v.Instances[s.Status.MovingFrom], "moved", node
			} else if v.Now.Sub(s.Status.Moved)-minReady < moveSettle {
				return
			}
		}
	}
	if v.disrupt(stop, reason) {
		v.pinMove(copies, to)
		s.Status.MovingFrom, s.Status.Moving = "", ""
	}
}
