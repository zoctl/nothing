package ctrl

import (
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// pools sizes each pool: more machines when work waits for a node that a
// new one would have room for, one fewer when a node has been idle long
// enough. Shrinking only drains the node and lists it in Removing; the
// server's actuator takes the machine away and deletes the node, and the
// next tick lowers Desired.
func pools(v *View) {
	for _, name := range sorted(v.Pools) {
		p := v.Pools[name]
		st := p.Status
		st.Idle, st.Removing = maps.Clone(st.Idle), maps.Clone(st.Removing)
		if st.Idle == nil {
			st.Idle = map[string]time.Time{}
		}
		if st.Removing == nil {
			st.Removing = map[string]time.Time{}
		}
		v.pool(p, &st)
		if len(st.Idle) == 0 {
			st.Idle = nil
		}
		if len(st.Removing) == 0 {
			st.Removing = nil
		}
		if !samePoolStatus(st, p.Status) {
			p.Status = st
			save(v, p)
		}
	}
}

func (v *View) pool(p *spec.Pool, st *spec.PoolStatus) {
	sp := &p.Spec
	sel := spec.Selector(sp.Labels)

	// A removed node's machine is gone: the pool is one smaller.
	for n := range st.Removing {
		if v.Nodes[n] == nil {
			delete(st.Removing, n)
			st.Desired = max(st.Desired-1, 0)
		}
	}
	var ready []*spec.Node
	for _, name := range sorted(v.Nodes) {
		n := v.Nodes[name]
		if !sel.Matches(NodeLabels(n)) || !n.Status.Ready {
			continue
		}
		if _, ok := st.Removing[name]; ok {
			continue
		}
		ready = append(ready, n)
	}
	st.Nodes = len(ready)

	// Machines asked for that haven't joined yet count as room, for Boot.
	booting := 0
	if expect := st.Desired - len(st.Removing); len(ready) < expect && v.Now.Sub(st.Changed) < sp.Boot.D() {
		booting = expect - len(ready)
	}
	waiting := v.waiting(p)
	need := max(waiting-booting, 0)
	calm := v.Now.Sub(st.Changed) >= sp.Cooldown.D()

	var msg []string
	switch {
	case st.Desired < sp.Min:
		st.Desired, st.Changed = sp.Min, v.Now
	case st.Desired > sp.Max:
		st.Desired, st.Changed = sp.Max, v.Now
	case need > 0 && st.Desired >= sp.Max:
		msg = append(msg, fmt.Sprintf("at max %d, work for %d more waits", sp.Max, need))
	case need > 0 && calm:
		st.Desired, st.Changed = min(st.Desired+need, sp.Max), v.Now
	case need > 0:
		msg = append(msg, fmt.Sprintf("work for %d more waits for the cooldown", need))
	case waiting == 0 && booting == 0 && calm && st.Desired-len(st.Removing) > len(ready):
		// Machines that never joined in Boot: stop asking for them.
		st.Desired, st.Changed = max(len(ready)+len(st.Removing), sp.Min), v.Now
	}
	if booting > 0 {
		msg = append(msg, fmt.Sprintf("%d booting", booting))
	} else if expect := st.Desired - len(st.Removing); len(ready) < expect && !st.Changed.Equal(v.Now) {
		msg = append(msg, fmt.Sprintf("%d asked for haven't joined", expect-len(ready)))
	}

	// Idle nodes: nothing running but every-node work.
	for n := range st.Idle {
		if v.Nodes[n] == nil {
			delete(st.Idle, n)
		}
	}
	var oldest string
	for _, n := range ready {
		if v.busy(n.Name) || (v.Leader != "" && n.Status.Address == v.Leader) {
			delete(st.Idle, n.Name)
			continue
		}
		since, ok := st.Idle[n.Name]
		if !ok {
			st.Idle[n.Name] = v.Now
			continue
		}
		if v.Now.Sub(since) >= sp.Idle.D() && (oldest == "" || since.Before(st.Idle[oldest])) {
			oldest = n.Name
		}
	}
	if oldest != "" && waiting == 0 && booting == 0 && calm && len(st.Removing) == 0 && st.Desired > sp.Min && len(ready) > sp.Min {
		n := v.Nodes[oldest]
		st.Removing[oldest] = v.Now
		delete(st.Idle, oldest)
		st.Changed = v.Now
		if !n.Spec.Drain {
			n.Spec.Drain = true
			save(v, n)
		}
	}
	for n := range st.Removing {
		msg = append(msg, "removing "+n)
	}
	st.Message = strings.Join(msg, "; ")
}

// busy says whether a node runs anything that keeps it: instances other
// than those of every-node services and jobs.
func (v *View) busy(node string) bool {
	for _, in := range v.Instances {
		if in.Spec.Node != node || !running(in) {
			continue
		}
		kind, name, _ := strings.Cut(in.Owner, "/")
		switch {
		case kind == spec.KindService && v.Services[name] != nil && v.Services[name].Spec.Every:
		case kind == spec.KindJob && v.Jobs[name] != nil && v.Jobs[name].Spec.Every:
		default:
			return true
		}
	}
	return false
}

// waiting is how many new machines of p the work that found no node
// would fill, packed in order.
func (v *View) waiting(p *spec.Pool) int {
	var ts []*spec.Template
	var owners []string
	for _, name := range sorted(v.Services) {
		s := v.Services[name]
		if s.Spec.Every || !unplaced(s.Status.Message) {
			continue
		}
		missing := s.Spec.ReplicaCount()
		for _, in := range v.owned(s.Ref()) {
			if live(in) {
				missing--
			}
		}
		for range missing {
			ts, owners = append(ts, &s.Spec.Template), append(owners, s.Ref())
		}
	}
	for _, name := range sorted(v.Jobs) {
		j := v.Jobs[name]
		if !j.Spec.Every && !j.Status.Done() && unplaced(j.Status.Message) {
			ts, owners = append(ts, &j.Spec.Template), append(owners, j.Ref())
		}
	}
	if len(ts) == 0 {
		return 0
	}
	type box struct {
		cpu, mem int
		ports    map[int]bool
		owners   map[string]bool
	}
	empty := v.newMachine(p)
	var boxes []*box
	for i, t := range ts {
		if v.fits(empty, t) != "" {
			continue // a new machine wouldn't help
		}
		var cpu, mem int
		if r := t.Resources; r != nil {
			cpu, mem = r.CPU, r.Memory
		}
		room := func(b *box) bool {
			if t.Placement.Spread == "node" && b.owners[owners[i]] {
				return false
			}
			if c := empty.Status.CPU; c > 0 && b.cpu+cpu > c {
				return false
			}
			if m := empty.Status.Memory; m > 0 && b.mem+mem > m {
				return false
			}
			for _, port := range t.Ports {
				if port.Port > 0 && b.ports[port.Port] {
					return false
				}
			}
			return true
		}
		var into *box
		for _, b := range boxes {
			if room(b) {
				into = b
				break
			}
		}
		if into == nil {
			into = &box{ports: map[int]bool{}, owners: map[string]bool{}}
			boxes = append(boxes, into)
		}
		into.cpu, into.mem, into.owners[owners[i]] = into.cpu+cpu, into.mem+mem, true
		for _, port := range t.Ports {
			if port.Port > 0 {
				into.ports[port.Port] = true
			}
		}
	}
	return len(boxes)
}

// unplaced is a status message from place finding no node.
func unplaced(msg string) bool {
	return strings.HasPrefix(msg, "no node fits") || msg == "no nodes"
}

// newMachine is the node a new machine of p would be.
func (v *View) newMachine(p *spec.Pool) *spec.Node {
	n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: p.Name + "-new", Labels: p.Spec.Labels}}
	n.Status = spec.NodeStatus{Ready: true, OS: p.Spec.Node.OS, Arch: p.Spec.Node.Arch, CPU: p.Spec.Node.CPU,
		Memory: p.Spec.Node.Memory, Runtimes: p.Spec.Node.Runtimes, Volumes: map[string]string{}}
	for _, vol := range p.Spec.Node.Volumes {
		n.Status.Volumes[vol] = ""
	}
	return n
}

func samePoolStatus(a, b spec.PoolStatus) bool {
	return a.Desired == b.Desired && a.Nodes == b.Nodes && a.Changed.Equal(b.Changed) && a.Message == b.Message &&
		maps.EqualFunc(a.Idle, b.Idle, time.Time.Equal) && maps.EqualFunc(a.Removing, b.Removing, time.Time.Equal)
}
