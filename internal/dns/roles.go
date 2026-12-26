package dns

import (
	"net/netip"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// NeedsLeader tells the agent to keep requesting full leader views even
// when no roles are currently held and no local work needs a confirmation.
func (z *Zone) NeedsLeader() bool { return len(z.single) != 0 }

func (z *Zone) singleName(q string) string {
	if !z.NeedsLeader() {
		return ""
	}
	if strings.HasPrefix(q, "_") {
		_, suffix, _ := strings.Cut(q, ".")
		q, _ = strings.CutPrefix(suffix, "_tcp.")
	}
	if z.single[q] {
		return q
	}
	return ""
}

// Count instances, not distinct addresses. A second claimant is a conflict
// even if it's on the same node or its node has disappeared from the watch.
func (z *Zone) singleHolders(nodes []*spec.Node, instances []*spec.Instance, ips map[string]netip.Addr) map[string]bool {
	ready := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		ready[n.Name] = n.Status.Ready
	}
	holders := make(map[string]bool, len(z.single))
	for _, in := range instances {
		svc, ok := strings.CutPrefix(in.Owner, spec.KindService+"/")
		if !ok || in.Spec.Desired != spec.DesiredRun || in.Status.Phase != spec.PhaseRunning {
			continue
		}
		suffix := "." + svc + "." + z.domain
		if host := in.Name + suffix; z.single[host] {
			// Instance names share the same namespace as role names.
			holders[host] = false
		}
		if !in.Status.Ready {
			continue
		}
		for _, role := range in.Status.Roles {
			name := role + suffix
			if !z.single[name] {
				continue
			}
			_, duplicate := holders[name]
			ip := ips[in.Spec.Node]
			holders[name] = !duplicate && ready[in.Spec.Node] && ip.IsValid() && !ip.IsUnspecified()
		}
	}
	return holders
}
