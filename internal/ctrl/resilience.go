package ctrl

import (
	"maps"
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
	return losses
}
