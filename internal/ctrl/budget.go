package ctrl

import (
	"fmt"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// One allowance per service for the whole pass, including drains before
// rollouts. Starts can't add to it until a later readiness report.
type budget struct {
	service   *spec.Service
	available int
	minReady  time.Duration
	held      map[string]bool
	blocked   string
}

// Don't borrow ordinals a manual scale-down is about to remove.
func (b *budget) protects(v *View, in *spec.Instance) bool {
	return v.ready(in, b.minReady) && !(b.service.Spec.Stable && in.Spec.Ordinal != nil && *in.Spec.Ordinal >= b.service.Spec.ReplicaCount())
}

func (v *View) initBudgets() {
	v.budgets = nil
	var held map[string]bool
	for _, s := range v.Services {
		if s.Spec.MinAvailable == 0 {
			continue
		}
		if v.budgets == nil {
			v.budgets = make(map[string]*budget)
			held = v.maintenanceRisks()
		}
		_, _, minReady := s.Spec.RolloutPolicy()
		b := &budget{service: s, minReady: minReady, held: held}
		for _, in := range v.owned(s.Ref()) {
			// A loss may sort after a drain. Check the node before nodes
			// marks all the instances on silent nodes lost.
			n := v.Nodes[in.Spec.Node]
			if n == nil || !n.Status.Ready || held[in.Spec.Node] || !b.protects(v, in) {
				continue
			}
			b.available++
		}
		v.budgets[s.Ref()] = b
	}
}

// disrupt is for voluntary service stops, not node loss, owner deletion
// or removing stable ordinals explicitly dropped from the spec.
func (v *View) disrupt(in *spec.Instance, reason string) bool {
	if b := v.budgets[in.Owner]; b != nil && b.protects(v, in) {
		left := b.available
		if !b.held[in.Spec.Node] {
			left--
		}
		if left < b.service.Spec.MinAvailable {
			if b.blocked == "" {
				b.blocked = fmt.Sprintf("minAvailable %d blocks %s on %s (%d available)", b.service.Spec.MinAvailable, reason, in.Spec.Node, b.available)
			}
			return false
		}
		b.available = left
	}
	v.stop(in, reason)
	return true
}
