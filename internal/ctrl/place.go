package ctrl

import (
	"fmt"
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

// schedulable nodes take new instances.
func schedulable(n *spec.Node) bool {
	return n.Status.Ready && !n.Spec.Unschedulable && !n.Spec.Drain
}

// fits says why t can't go on n, or "" when it can, given what's already
// there.
func (v *View) fits(n *spec.Node, t *spec.Template) string {
	return fitsBeside(n, t, func() *held { return v.usage(n.Name) })
}

// fitsBeside is fits given what the node's instances hold, which is asked
// for only when the node itself would do.
func fitsBeside(n *spec.Node, t *spec.Template, on func() *held) string {
	if !schedulable(n) {
		if !n.Status.Ready {
			return "not ready"
		}
		return "cordoned"
	}
	if len(t.Placement.Nodes) > 0 && !t.Placement.Nodes.Matches(NodeLabels(n)) {
		return "labels don't match"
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
	if r := t.Resources; r != nil {
		if n.Status.CPU > 0 && r.CPU > 0 && h.cpu+r.CPU > n.Status.CPU {
			return "not enough cpu"
		}
		if n.Status.Memory > 0 && r.Memory > 0 && h.mem+r.Memory > n.Status.Memory {
			return "not enough memory"
		}
	}
	return ""
}

// held is what the instances on a node hold: ports, cpu and memory, and
// for place how many of them count there and how many are the owner's.
type held struct {
	ports           map[int]bool
	cpu, mem        int
	siblings, total int
}

func (h *held) add(in *spec.Instance, owner string) {
	if holds(in) {
		for _, p := range in.Spec.Ports {
			if h.ports == nil {
				h.ports = map[int]bool{}
			}
			h.ports[p] = true
		}
		if r := in.Spec.Template.Resources; r != nil {
			h.cpu += r.CPU
			h.mem += r.Memory
		}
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
	h := &held{}
	for _, in := range v.Instances {
		if in.Spec.Node == node {
			h.add(in, "")
		}
	}
	return h
}

// place picks a node for one more instance of owner and its ports. why
// says what stopped every node when none fits.
func (v *View) place(owner string, t *spec.Template) (node string, ports map[string]int, why string) {
	return v.placeExcept(owner, t, nil)
}

func (v *View) placeExcept(owner string, t *spec.Template, reserved map[string]bool) (node string, ports map[string]int, why string) {
	type cand struct {
		name  string
		score int
	}
	var cands []cand
	reasons := map[string]int{}
	// One look at the instances for every node, made when the first node
	// that would do asks.
	var on map[string]*held
	none := &held{}
	for _, name := range sorted(v.Nodes) {
		n := v.Nodes[name]
		h := none
		r := fitsBeside(n, t, func() *held {
			if on == nil {
				on = make(map[string]*held, len(v.Nodes))
				for _, in := range v.Instances {
					x := on[in.Spec.Node]
					if x == nil {
						x = &held{}
						on[in.Spec.Node] = x
					}
					x.add(in, owner)
				}
			}
			if x := on[name]; x != nil {
				h = x
			}
			return h
		})
		if r != "" {
			reasons[r]++
			continue
		}
		if reserved[name] {
			reasons["reserved for maintenance"]++
			continue
		}
		if h.siblings > 0 && t.Placement.Spread == "node" {
			reasons["one per node"]++
			continue
		}
		score := h.siblings*100 + h.total
		if len(t.Placement.Prefer) > 0 && t.Placement.Prefer.Matches(NodeLabels(n)) {
			score -= 50
		}
		cands = append(cands, cand{name, score})
	}
	if len(cands) == 0 {
		if len(v.Nodes) == 0 {
			return "", nil, "no nodes"
		}
		var parts []string
		for r, c := range reasons {
			parts = append(parts, fmt.Sprintf("%d %s", c, r))
		}
		sort.Strings(parts)
		return "", nil, "no node fits: " + strings.Join(parts, ", ")
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].score < cands[j].score })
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
