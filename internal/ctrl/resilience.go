package ctrl

import (
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// ServiceLoss counts live instances lost and ready instances left before
// any replacements start. Placed lists one node per replacement that fits.
type ServiceLoss struct {
	Name            string
	Lost, Ready     int
	Volumes, Placed []string
	Unplaced        int
	Reason          string
}

// SimulateLoss tests replacement capacity, not a rollout or a rebalance.
// Only the scratch view gains instances. Existing objects are read-only;
// even the owner index and ID generator are private to this scenario.
func SimulateLoss(base *View, lost []string) []ServiceLoss {
	losses, _ := simulateLoss(base, lost)
	return losses
}

// Spare is the percentage of remaining schedulable capacity not reserved
// after replacements. Round down so a whole-percent gate is exact.
type Spare struct {
	CPU    int `json:"cpu"`
	Memory int `json:"memory"`
}

// SimulateRecovery measures spare capacity only if all replacements fit.
// Callers check quorum separately. An incomplete inventory isn't a pass.
func SimulateRecovery(base *View, lost []string) ([]ServiceLoss, *Spare) {
	losses, after := simulateLoss(base, lost)
	for _, loss := range losses {
		if loss.Unplaced != 0 {
			return losses, nil
		}
	}
	type room struct{ cpu, memory int64 }
	free := make(map[string]*room, len(after.Nodes))
	var cpu, memory int64
	for name, n := range after.Nodes {
		if !schedulable(n) {
			continue
		}
		c, m := int64(n.Status.CPU), int64(n.Status.Memory)
		if c <= 0 || m <= 0 || c > math.MaxInt64/100-cpu || m > math.MaxInt64/100-memory {
			return losses, nil
		}
		cpu += c
		memory += m
		free[name] = &room{c, m}
	}
	if cpu == 0 {
		return losses, nil
	}
	// Subtract rather than sum claims: a node can be overcommitted and
	// even a sum that overflows must not turn into spare capacity.
	for _, in := range after.Instances {
		n, r := free[in.Spec.Node], in.Spec.Template.Resources
		if n == nil || r == nil || !holds(in) {
			continue
		}
		if r.CPU < 0 || r.Memory < 0 {
			return losses, nil
		}
		n.cpu = max(0, n.cpu-int64(r.CPU))
		n.memory = max(0, n.memory-int64(r.Memory))
	}
	var freeCPU, freeMemory int64
	for _, n := range free {
		freeCPU += n.cpu
		freeMemory += n.memory
	}
	return losses, &Spare{CPU: int(100 * freeCPU / cpu), Memory: int(100 * freeMemory / memory)}
}

func simulateLoss(base *View, lost []string) ([]ServiceLoss, *View) {
	before := View{Instances: base.Instances}
	v := View{Now: base.Now, Nodes: maps.Clone(base.Nodes), Instances: maps.Clone(base.Instances)}
	v.defaults()
	for _, name := range lost {
		delete(v.Nodes, name)
	}
	// Simulate committed loss, not a pending write that might conflict.
	for id, in := range v.Instances {
		if slices.Contains(lost, in.Spec.Node) {
			delete(v.Instances, id)
		}
	}
	var losses []ServiceLoss
	for _, name := range sorted(base.Services) {
		s := base.Services[name]
		_, _, minReady := s.Spec.RolloutPolicy()
		l := ServiceLoss{Name: name}
		left := 0
		var pinned []string
		for _, in := range before.owned(s.Ref()) {
			if !live(in) {
				continue
			}
			node := in.Spec.Node
			if !slices.Contains(lost, node) {
				if n := v.Nodes[node]; n != nil && n.Status.Ready {
					left++
					if v.ready(in, minReady) {
						l.Ready++
					}
				}
				continue
			}
			l.Lost++
			for _, m := range in.Spec.Template.Volumes {
				l.Volumes = append(l.Volumes, node+"/"+m.Volume)
			}
			if s.Spec.Stable && in.Spec.Ordinal != nil && *in.Spec.Ordinal < s.Spec.ReplicaCount() {
				pinned = append(pinned, in.Name+" on "+node)
			}
		}
		if l.Lost == 0 {
			continue
		}
		slices.Sort(l.Volumes)
		l.Volumes = slices.Compact(l.Volumes)
		switch {
		case s.Spec.Every:
			// The lost nodes no longer need their per-node copies.
		case s.Spec.Stable:
			if len(pinned) > 0 {
				l.Unplaced = len(pinned)
				l.Reason = "stable instances pinned: " + strings.Join(pinned, ", ")
			}
		default:
			// Don't replace surge instances or fill unrelated deficits.
			need := min(l.Lost, s.Spec.ReplicaCount()-left)
			for len(l.Placed) < need {
				node, ports, why := v.place(s.Ref(), &s.Spec.Template)
				if node == "" {
					l.Unplaced, l.Reason = need-len(l.Placed), why
					break
				}
				// Reserve ports, resources and spread for later placements.
				v.newInstance(spec.KindService, name, s.Generation, s.Labels, &s.Spec.Template, node, ports, "")
				l.Placed = append(l.Placed, node)
			}
		}
		losses = append(losses, l)
	}
	return losses, &v
}
