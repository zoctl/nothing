package ctrl

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// Dynamic ports come from this range.
const (
	PortMin = 20000
	PortMax = 31999
)

// NodeLabels are a node's labels plus os, arch and name, so placement can
// select on them.
func NodeLabels(n *spec.Node) map[string]string {
	l := map[string]string{"os": n.Status.OS, "arch": n.Status.Arch, "name": n.Name}
	for k, v := range n.Labels {
		l[k] = v
	}
	return l
}

// Dedicated workers don't count toward every-node targets or ordinary spare capacity.
func schedulable(n *spec.Node) bool {
	return n.Status.Ready && !n.Spec.Unschedulable && !n.Spec.Drain && n.Status.WorkspaceRun == "" && !n.Status.RecoveryOnly
}

// fits says why t can't go on n, or "" when it can, given what's already
// there.
func (v *View) fits(n *spec.Node, t *spec.Template) string {
	return v.fitsOnNode(n, t, false, func() *held { return v.usage(n.Name) })
}

const waitingForPlacement = "waiting for placement heartbeat"
const recoveryReserved = "reserved for node loss"

func needsPlacementHeartbeat(t *spec.Template) bool {
	return len(t.Placement.Avoid) != 0 || t.Resources.ReservesStorage()
}

func (v *View) pinPlacement(node string, t *spec.Template) {
	if len(t.Placement.Topology) > 0 {
		// Both the label inventory and sibling counts must still match at append.
		v.Atomic, v.CheckPlacementIndex = true, true
	}
	_, worker := v.WorkerGrants[node]
	if needsPlacementHeartbeat(t) || worker || v.Nodes[node].Status.WorkspaceRun != "" || v.Nodes[node].Status.RecoveryOnly {
		v.pinNode(node)
	}
}

func (v *View) pinNode(node string) {
	if v.PlacementNodes == nil {
		v.PlacementNodes = make(map[string]uint64)
	}
	v.PlacementNodes[node] = v.Nodes[node].Version
}

// A worker can still be ready after losing its key. Block new work, not
// existing assignments: revocation isn't evidence that they stopped.
func (v *View) workerBlock(n *spec.Node) string {
	grant, worker := v.WorkerGrants[n.Name]
	if !worker && ((n.Status.WorkspaceRun == "" && !n.Status.Enrolled) || v.LeaderSince.IsZero()) {
		return ""
	}
	if !v.Now.Before(grant.Expires) {
		return "worker credential unavailable"
	}
	if !grant.Confirmed || !v.Seen[n.Name].After(v.LeaderSince) {
		return waitingForPlacement
	}
	return ""
}

// Load rebalancing only knows the destination's usage. Leave moves that
// require checking other nodes to place (including moves to preferred nodes).
func (v *View) fitsBeside(n *spec.Node, t *spec.Template, on func() *held) string {
	if len(t.Placement.DomainKeys()) != 0 || len(t.Placement.Topology) != 0 {
		return "can't verify failure domain from one node"
	}
	return v.fitsOnNode(n, t, false, on)
}

// fitsOnNode checks local requirements. Ask what the instances hold only
// when the node itself would do.
func (v *View) fitsOnNode(n *spec.Node, t *spec.Template, recovery bool, on func() *held) string {
	if !n.Status.Ready {
		return "not ready"
	}
	if n.Spec.Unschedulable || n.Spec.Drain {
		return "cordoned"
	}
	if n.Status.RecoveryOnly && !recovery {
		return recoveryReserved
	}
	if pin := n.Status.WorkspaceRun; pin != "" {
		if t.WorkspaceKey() != pin {
			return "reserved for workspace " + pin
		}
		if v.Runs == nil {
			return "workspace grant not checked in this report"
		}
		r := v.Runs[t.Workspace]
		if r == nil || r.UID != t.WorkspaceUID || !v.exists(r.Owner) || !spec.WorkspaceActive(r, n.Name) {
			return "workspace run not active here"
		}
	} else if t.DedicatedWorker {
		return "requires a dedicated worker"
	}
	var labels map[string]string
	if len(t.Placement.Nodes) > 0 || len(t.Placement.DomainKeys()) > 0 || len(t.Placement.Topology) > 0 {
		labels = NodeLabels(n)
	}
	if !t.Placement.Nodes.Matches(labels) {
		return "labels don't match"
	}
	for _, key := range t.Placement.DomainKeys() {
		if labels[key] == "" {
			return "missing failure domain label " + key
		}
	}
	if v.incomplete && len(t.Placement.Topology) > 0 {
		return "waiting for complete topology inventory"
	}
	for _, rule := range t.Placement.Topology {
		if !slices.Contains(rule.Values, labels[rule.Key]) {
			return "missing or unlisted topology label " + rule.Key
		}
	}
	if why := v.workerBlock(n); why != "" {
		return why
	}
	// Elections seed Seen from the store. Confirm opt-in offers and
	// readings with this leader. Offline reports have no clock.
	if (needsPlacementHeartbeat(t) || n.Status.RecoveryOnly) && !v.LeaderSince.IsZero() && !v.Seen[n.Name].After(v.LeaderSince) {
		return waitingForPlacement
	}
	for _, condition := range t.Placement.Avoid {
		switch n.Status.Pressure[condition] {
		case "clear":
		case "high":
			return condition + " high"
		default:
			return condition + " unknown"
		}
	}
	runs := []*spec.Run{&t.Run}
	for i := range t.Sidecars {
		runs = append(runs, &t.Sidecars[i].Run)
	}
	for _, r := range runs {
		if rt := r.RuntimeOf(); !n.Status.Has(rt) {
			if rt == spec.RuntimeImage {
				rt = "container runtime"
			}
			return "no " + rt
		}
	}
	for _, m := range t.Volumes {
		if _, ok := n.Status.Volumes[m.Volume]; !ok {
			return "no volume " + m.Volume
		}
	}
	h := on()
	// The template's own static ports count as taken too: for a second
	// one of the same number, and against the dynamic range.
	dynamic, static := 0, 0
	for i, p := range t.Ports {
		if p.Port <= 0 {
			dynamic++
			continue
		}
		if h.ports[p.Port] {
			return fmt.Sprintf("port %d taken", p.Port)
		}
		for _, q := range t.Ports[:i] {
			if q.Port == p.Port {
				return fmt.Sprintf("port %d taken", p.Port)
			}
		}
		if p.Port >= PortMin && p.Port <= PortMax {
			static++
		}
	}
	if dynamic > 0 {
		free := PortMax - PortMin + 1 - static
		for p := range h.ports {
			if p >= PortMin && p <= PortMax {
				free--
			}
		}
		if dynamic > free {
			return "no free ports"
		}
	}
	return h.resourceFit(n, t.Resources)
}

func (h *held) resourceFit(n *spec.Node, r *spec.Resources) string {
	if r != nil {
		if n.Status.CPU > 0 && r.CPU > 0 && h.cpu+r.CPU > n.Status.CPU {
			return "not enough cpu"
		}
		if n.Status.Memory > 0 && r.Memory > 0 && h.mem+r.Memory > n.Status.Memory {
			return "not enough memory"
		}
		// Unlike CPU and memory, storage has no automatic offer.
		if r.Disk > 0 && h.disk+int64(r.Disk) > int64(n.Status.Disk) {
			return "not enough disk"
		}
		if r.IOPS > 0 && h.iops+int64(r.IOPS) > int64(n.Status.IOPS) {
			return "not enough iops"
		}
	}
	return ""
}

// held is what the instances on a node hold: ports and resources, and
// for place how many of them count there and how many are the owner's.
type held struct {
	ports           map[int]bool
	cpu, mem        int
	disk, iops      int64 // claims can exceed a 32-bit offer after a capacity reduction
	siblings, total int
	neighbor        bool // a live assignment of the affinity target
}

func (h *held) reserve(r *spec.Resources) {
	if r != nil {
		h.cpu += r.CPU
		h.mem += r.Memory
		h.disk += int64(r.Disk)
		h.iops += int64(r.IOPS)
	}
}

func (h *held) add(in *spec.Instance, owner string) {
	if holds(in) {
		for _, p := range in.Spec.Ports {
			if h.ports == nil {
				h.ports = map[int]bool{}
			}
			h.ports[p] = true
		}
		h.reserve(in.Spec.Template.Resources)
	}
	if live(in) || in.Spec.Ordinal != nil {
		h.total++
		if in.Owner == owner {
			h.siblings++
		}
	}
}

// usage is what the instances on one node hold.
func (v *View) usage(node string) *held {
	return v.usageExcept(node, nil)
}

func (v *View) usageExcept(node string, skip *spec.Instance) *held {
	h := &held{}
	for _, in := range v.Instances {
		if in != skip && in.Spec.Node == node {
			h.add(in, "")
		}
	}
	return h
}

type domainValue struct{ key, value string }

const unknownDomain = "\x00"

// A stop doesn't free the domain until the store shows a terminal phase.
// Even a loss declared this tick can lose its version check to an agent report.
func (v *View) heldDomain(in *spec.Instance, key string) string {
	if !running(in) {
		if _, pending := v.w.at[in.Ref()]; !pending {
			return ""
		}
	}
	if n := v.Nodes[in.Spec.Node]; n != nil {
		return NodeLabels(n)[key]
	}
	return unknownDomain
}

type topologyUsage struct {
	all, current map[domainValue]int
}

// Count desired assignments, including earlier placements in this pass. Scan
// Instances directly: rollout probes temporarily remove a copy from this map.
func (v *View) topologyCounts(owner string, rules []spec.TopologySpread) *topologyUsage {
	if len(rules) == 0 {
		return nil
	}
	counts := &topologyUsage{all: make(map[domainValue]int), current: make(map[domainValue]int)}
	svc := v.Services[strings.TrimPrefix(owner, "Service/")]
	for _, in := range v.Instances {
		if in.Owner != owner || !live(in) {
			continue
		}
		if n := v.Nodes[in.Spec.Node]; n != nil {
			labels := NodeLabels(n)
			// A surge must fit both now and after the old copies stop.
			keep := svc == nil || (v.current(in, svc) && !(svc.Spec.MinAvailable > 0 && n.Spec.Drain))
			for _, rule := range rules {
				d := domainValue{rule.Key, labels[rule.Key]}
				counts.all[d]++
				if keep {
					counts.current[d]++
				}
			}
		}
	}
	return counts
}

// A deficit elsewhere must not prevent an underfilled domain catching up.
// Count only real assignments toward the floor, not speculative Pool claims.
func (u *topologyUsage) room(rule spec.TopologySpread, value string) int {
	remaining := func(counts map[domainValue]int) int {
		floor := counts[domainValue{rule.Key, value}]
		for _, other := range rule.Values {
			floor = min(floor, counts[domainValue{rule.Key, other}])
		}
		return rule.MaxSkew - (counts[domainValue{rule.Key, value}] - floor)
	}
	return min(remaining(u.all), remaining(u.current))
}

// resourceScore ranks the fullest resource the new instance reserves.
// Missing CPU or memory totals still fit but rank after known fractions.
// Storage reservations already passed a positive offer check.
func (h *held) resourceScore(n *spec.Node, r *spec.Resources, strategy string) float64 {
	peak, ok := h.peak(n, r, 1)
	if !ok {
		return 2 // known scores are in [-1, 1]
	}
	if strategy == "binpack" {
		return -peak
	}
	return peak
}

// peak measures just the resources r reserves, with delta copies added
// to or removed from this node. An unknown total can't justify a move.
func (h *held) peak(n *spec.Node, r *spec.Resources, delta int) (float64, bool) {
	if r.CPU > 0 && n.Status.CPU <= 0 || r.Memory > 0 && n.Status.Memory <= 0 ||
		r.Disk > 0 && n.Status.Disk <= 0 || r.IOPS > 0 && n.Status.IOPS <= 0 {
		return 0, false
	}
	var peak float64
	if r.CPU > 0 {
		peak = (float64(h.cpu) + float64(delta*r.CPU)) / float64(n.Status.CPU)
	}
	if r.Memory > 0 {
		peak = max(peak, (float64(h.mem)+float64(delta*r.Memory))/float64(n.Status.Memory))
	}
	if r.Disk > 0 {
		peak = max(peak, float64(h.disk+int64(delta)*int64(r.Disk))/float64(n.Status.Disk))
	}
	if r.IOPS > 0 {
		peak = max(peak, float64(h.iops+int64(delta)*int64(r.IOPS))/float64(n.Status.IOPS))
	}
	return peak, true
}

// place picks a node for one more instance of owner and its ports. why
// says what stopped every node when none fits.
func (v *View) place(owner string, t *spec.Template) (node string, ports map[string]int, why string) {
	return v.placeExcept(owner, t, nil)
}

func (v *View) placeExcept(owner string, t *spec.Template, reserved map[string]bool) (node string, ports map[string]int, why string) {
	return v.rankPlacement(owner, t, reserved, false, nil)
}

// The optional trace records exactly the filters and final order used for
// one new assignment. Don't pay for a per-node report on the controller path.
func (v *View) rankPlacement(owner string, t *spec.Template, reserved map[string]bool, recovery bool, trace map[string]NodeFit) (node string, ports map[string]int, why string) {
	type cand struct {
		name          string
		score         int
		affinityMatch bool
		resources     float64
		total         int
	}
	affinity := t.Placement.Affinity
	var target string
	if affinity != nil {
		target = spec.KindService + "/" + affinity.Service
	}
	strategy := t.Placement.Strategy
	if r := t.Resources; r == nil || r.CPU == 0 && r.Memory == 0 && !r.ReservesStorage() {
		strategy = ""
	}
	var cands []cand
	reasons := map[string]int{}
	// One look at the instances for every node, made when the first node
	// that would do asks.
	var on map[string]*held
	keys := t.Placement.DomainKeys()
	counts := v.topologyCounts(owner, t.Placement.Topology)
	occupied := map[domainValue]bool{}
	none := &held{}
	for _, name := range sorted(v.Nodes) {
		n := v.Nodes[name]
		h := none
		r := v.fitsOnNode(n, t, recovery, func() *held {
			if on == nil {
				on = make(map[string]*held, len(v.Nodes))
				for _, in := range v.Instances {
					x := on[in.Spec.Node]
					if x == nil {
						x = &held{}
						on[in.Spec.Node] = x
					}
					x.add(in, owner)
					if affinity != nil && in.Owner == target && live(in) {
						x.neighbor = true
					}
					if in.Owner == owner {
						for _, key := range keys {
							if value := v.heldDomain(in, key); value != "" {
								occupied[domainValue{key, value}] = true
							}
						}
					}
				}
			}
			if x := on[name]; x != nil {
				h = x
			}
			return h
		})
		switch {
		case v.TenantWorkers[name] != v.TenantOwners[owner]:
			r = "outside tenant placement"
		case v.TenantWorkers[name] != "" && (!slices.Contains(n.Status.Limits, "cpu") || !slices.Contains(n.Status.Limits, "memory")):
			r = "tenant requires CPU and memory cgroups"
		case r != "":
		case reserved[name]:
			r = "reserved for maintenance"
		case h.siblings > 0 && t.Placement.Spread == "node":
			r = "one per node"
		case len(keys) != 0:
			labels := NodeLabels(n)
			for _, key := range keys {
				if occupied[domainValue{key, unknownDomain}] {
					r = "waiting for node loss to commit"
					break
				}
				if value := labels[key]; occupied[domainValue{key, value}] {
					r = "failure domain " + key + "=" + value + " already in use"
					break
				}
			}
		}
		if r == "" && counts != nil {
			labels := NodeLabels(n)
			for _, rule := range t.Placement.Topology {
				value := labels[rule.Key]
				if counts.room(rule, value) <= 0 {
					r = fmt.Sprintf("topology %s=%s would exceed maxSkew %d", rule.Key, value, rule.MaxSkew)
					break
				}
			}
		}
		if r != "" {
			reasons[r]++
			if trace != nil {
				trace[name] = rejection(n, t, h, r)
			}
			continue
		}
		c := cand{name: name, score: h.siblings * 100}
		if len(t.Placement.Prefer) > 0 && t.Placement.Prefer.Matches(NodeLabels(n)) {
			c.score -= 50
		}
		if affinity != nil {
			c.affinityMatch = h.neighbor == (affinity.Mode == "near")
		}
		// Preserve the existing count weighting unless affinity or a
		// resource strategy puts instance count last.
		if strategy == "" && affinity == nil {
			c.score += h.total
		} else {
			if strategy != "" {
				c.resources = h.resourceScore(n, t.Resources, strategy)
			}
			c.total = h.total
		}
		cands = append(cands, c)
	}
	if len(cands) == 0 {
		if len(v.Nodes) == 0 {
			return "", nil, "no nodes"
		}
		// Don't ask a Pool for new machines while existing nodes may fit.
		if reasons[waitingForPlacement] != 0 {
			return "", nil, waitingForPlacement
		}
		var parts []string
		for r, c := range reasons {
			parts = append(parts, fmt.Sprintf("%d %s", c, r))
		}
		sort.Strings(parts)
		return "", nil, "no node fits: " + strings.Join(parts, ", ")
	}
	sort.SliceStable(cands, func(i, j int) bool {
		a, b := cands[i], cands[j]
		// Keep the reserve available for a replacement with no other fit.
		if recovery && v.Nodes[a.name].Status.RecoveryOnly != v.Nodes[b.name].Status.RecoveryOnly {
			return !v.Nodes[a.name].Status.RecoveryOnly
		}
		if a.score != b.score {
			return a.score < b.score
		}
		if a.affinityMatch != b.affinityMatch {
			return a.affinityMatch
		}
		if a.resources != b.resources {
			return a.resources < b.resources
		}
		return a.total < b.total
	})
	if trace != nil {
		for i, c := range cands {
			f := NodeFit{Node: c.name, Rank: i + 1}
			if affinity != nil {
				result := "unmet"
				if c.affinityMatch {
					result = "met"
				}
				f.Hint = fmt.Sprintf("%s %s: preference %s", affinity.Mode, target, result)
			}
			trace[c.name] = f
		}
	}
	node = cands[0].name
	return node, v.ports(node, t), ""
}

// ports assigns host ports on node: static ones as asked, dynamic ones
// the lowest free in range, which fits has checked there are enough of.
func (v *View) ports(node string, t *spec.Template) map[string]int {
	if len(t.Ports) == 0 {
		return nil
	}
	used := v.usage(node).ports
	if used == nil {
		used = map[int]bool{}
	}
	// Its own static ports first, so a dynamic one before them in the
	// list doesn't take the same number.
	for _, p := range t.Ports {
		if p.Port > 0 {
			used[p.Port] = true
		}
	}
	out := map[string]int{}
	next := PortMin
	for _, p := range t.Ports {
		if p.Port > 0 {
			out[p.Name] = p.Port
			continue
		}
		for next <= PortMax && used[next] {
			next++
		}
		out[p.Name] = next
		used[next] = true
	}
	return out
}
