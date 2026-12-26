package dns

import (
	"iter"
	"maps"
	"net/netip"
	"slices"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// NeedsLeader tells the agent to keep requesting full leader views even
// when no roles are currently held and no local work needs a confirmation.
func (z *Zone) NeedsLeader() bool { return z.requireFresh || len(z.single) != 0 }

func (z *Zone) singleName(q string) string {
	if len(z.single) == 0 {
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

// SingleRoleNode returns the node claiming ROLE.SERVICE, or an empty
// string for a missing or ambiguous claim. The caller checks the node.
func SingleRoleNode(name string, instances map[string]*spec.Instance) string {
	return claimants(map[string]bool{name: true}, "", maps.Values(instances))[name]
}

func (z *Zone) singleHolders(nodes []*spec.Node, instances []*spec.Instance, ips map[string]netip.Addr) map[string]bool {
	ready := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		ready[n.Name] = n.Status.Ready
	}
	holders := make(map[string]bool, len(z.single))
	for name, node := range claimants(z.single, "."+z.domain, slices.Values(instances)) {
		ip := ips[node]
		holders[name] = node != "" && ready[node] && ip.IsValid() && !ip.IsUnspecified()
	}
	return holders
}

// Count instances, not distinct addresses. A second claimant is a conflict
// even if it's on the same node or its node has disappeared from the watch.
func claimants(roles map[string]bool, zone string, instances iter.Seq[*spec.Instance]) map[string]string {
	holders := make(map[string]string, len(roles))
	for in := range instances {
		svc, ok := strings.CutPrefix(in.Owner, spec.KindService+"/")
		if !ok || in.Spec.Desired != spec.DesiredRun || in.Status.Phase != spec.PhaseRunning {
			continue
		}
		suffix := "." + svc + zone
		if host := in.Name + suffix; roles[host] {
			// Instance names share the same namespace as role names.
			holders[host] = ""
		}
		if !in.Status.Ready {
			continue
		}
		for _, role := range in.Status.Roles {
			name := role + suffix
			if !roles[name] {
				continue
			}
			if _, duplicate := holders[name]; duplicate {
				holders[name] = ""
			} else {
				holders[name] = in.Spec.Node
			}
		}
	}
	return holders
}
