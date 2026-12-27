package ctrl

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// One replica can claim several labels. Count the replica only once
// against pending work while reserving every label against later Pools.
type poolClaims struct {
	replicas int
	used     map[domainValue]int
}

type poolSupply struct {
	pool    *spec.Pool
	status  spec.PoolStatus
	ready   []*spec.Node
	booting int
}

// pools sizes each pool: more machines when work waits for a node that a
// new one would have room for, one fewer when a node has been idle long
// enough. Shrinking only drains the node and lists it in Removing; the
// server's actuator takes the machine away and deletes the node, and the
// next tick lowers Desired.
func pools(v *View) map[string]poolClaims {
	claimed := make(map[string]poolClaims) // owner -> work covered this tick
	// Pack machines already on the way (or required by min) before
	// buying capacity anywhere, even in a lexically earlier Pool.
	plans := make([]poolSupply, 0, len(v.Pools))
	for _, name := range sorted(v.Pools) {
		p := v.Pools[name]
		plan := v.poolSupply(p)
		capacity := plan.booting
		if plan.status.Desired < p.Spec.Min {
			capacity = p.Spec.Min - len(plan.status.Removing) - len(plan.ready)
		}
		if capacity > 0 {
			v.waiting(p, claimed, capacity)
		}
		plans = append(plans, plan)
	}
	for _, plan := range plans {
		v.sizePool(&plan, claimed)
		p, st := plan.pool, plan.status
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
	return claimed
}

func (v *View) poolSupply(p *spec.Pool) poolSupply {
	st := p.Status
	st.Idle, st.Removing = maps.Clone(st.Idle), maps.Clone(st.Removing)
	if st.Idle == nil {
		st.Idle = map[string]time.Time{}
	}
	if st.Removing == nil {
		st.Removing = map[string]time.Time{}
	}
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
		if v.TenantWorkers[name] != "" || n.Status.WorkspaceRun != "" || !sel.Matches(NodeLabels(n)) || !n.Status.Ready {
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
	if expect := min(st.Desired, sp.Max) - len(st.Removing); len(ready) < expect && v.Now.Sub(st.Changed) < sp.Boot.D() {
		booting = expect - len(ready)
	}
	return poolSupply{p, st, ready, booting}
}

func (v *View) sizePool(plan *poolSupply, claimed map[string]poolClaims) {
	p, st := plan.pool, &plan.status
	ready, booting := plan.ready, plan.booting
	sp := &p.Spec
	calm := v.Now.Sub(st.Changed) >= sp.Cooldown.D()
	limit := sp.GrowthLimit()
	room := 0
	if calm && st.Desired >= sp.Min {
		room = max(limit-st.Desired, 0)
		if sp.MaxGrowth > 0 {
			room = min(room, sp.MaxGrowth)
		}
	}
	need := v.waiting(p, claimed, room)

	before := *st // after accounting for machines already removed
	reserved := v.maintenanceReservations()
	var msg []string
	switch {
	case st.Desired < sp.Min:
		st.Desired, st.Changed = sp.Min, v.Now
	case st.Desired > sp.Max:
		st.Desired, st.Changed = sp.Max, v.Now
	case need > 0 && st.Desired >= sp.Max:
		msg = append(msg, fmt.Sprintf("at max %d, work for %d more waits", sp.Max, need))
	case need > 0 && room > 0:
		growth := min(need, room)
		st.Desired, st.Changed = st.Desired+growth, v.Now
		if need > growth && st.Desired < limit {
			msg = append(msg, fmt.Sprintf("maxGrowth %d, work for %d more waits", sp.MaxGrowth, need-growth))
		}
	case need > 0 && st.Desired < limit:
		msg = append(msg, fmt.Sprintf("work for %d more waits for the cooldown", need))
	case need == 0 && booting == 0 && calm && st.Desired-len(st.Removing) > len(ready):
		// Machines that never joined in Boot: stop asking for them.
		st.Desired, st.Changed = max(len(ready)+len(st.Removing), sp.Min), v.Now
	}
	// A rebooting machine can look like a failed join. An untargeted
	// resize would let the provider pick which machine to remove.
	if st.Desired < before.Desired && v.PoolHeld(p, "") {
		st.Desired, st.Changed = before.Desired, before.Changed
		msg = append(msg, "shrink deferred for a reserved node")
	}
	if limit < sp.Max && (st.Desired > limit || st.Desired == limit && need > room) {
		msg = append(msg, fmt.Sprintf("hourly budget allows %d machines, %d desired", limit, st.Desired))
	}
	if booting > 0 {
		msg = append(msg, fmt.Sprintf("%d booting", booting))
	} else if expect := st.Desired - len(st.Removing); len(ready) < expect && !st.Changed.Equal(v.Now) {
		msg = append(msg, fmt.Sprintf("%d asked for haven't joined", expect-len(ready)))
	}

	// Idle nodes: nothing running but every-node work.
	for n := range st.Idle {
		if v.Nodes[n] == nil || reserved[n] {
			delete(st.Idle, n)
		}
	}
	var oldest string
	for _, n := range ready {
		if reserved[n.Name] || n.Status.RecoveryOnly || v.busy(n.Name) || (v.Leader != "" && n.Status.Address == v.Leader) {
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
	if oldest != "" && need == 0 && booting == 0 && calm && len(st.Removing) == 0 && st.Desired > sp.Min && len(ready) > sp.Min {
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

// PoolHeld protects maintenance and recovery nodes even after a drain
// timeout. For a provider-selected removal, check the whole Pool.
func (v *View) PoolHeld(p *spec.Pool, node string) bool {
	reserved := v.maintenanceReservations()
	if node != "" {
		return reserved[node] || v.Nodes[node] != nil && v.Nodes[node].Status.RecoveryOnly
	}
	for _, n := range v.Nodes {
		if n.Status.RecoveryOnly && spec.Selector(p.Spec.Labels).Matches(NodeLabels(n)) {
			return true
		}
	}
	for name := range reserved {
		n := v.Nodes[name]
		if n == nil || spec.Selector(p.Spec.Labels).Matches(NodeLabels(n)) {
			return true
		}
	}
	return false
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

// waiting packs unclaimed demand and returns how many machines it would
// fill. Only the first capacity machines count against later plans.
func (v *View) waiting(p *spec.Pool, claimed map[string]poolClaims, capacity int) int {
	domains := make(map[string][]domainValue)
	var ts []*spec.Template
	var owners []string
	var empty *spec.Node
	add := func(owner string, t *spec.Template, missing int) {
		if missing <= 0 || v.TenantOwners[owner] != "" {
			return
		}
		if empty == nil {
			empty = v.newMachine(p)
		}
		// A Pool advertises static offers, not heartbeat evidence. Never
		// charge a real node's claims against this hypothetical name.
		if (&View{}).fits(empty, t) != "" {
			return // a new machine wouldn't help
		}
		missing -= claimed[owner].replicas
		if missing <= 0 {
			return
		}
		// Only the built-in name differs across new machines in a Pool.
		var offered []domainValue
		for _, key := range t.Placement.DomainKeys() {
			if key == "name" && empty.Labels[key] == "" {
				continue
			}
			value := NodeLabels(empty)[key]
			d := domainValue{key, value}
			if claimed[owner].used[d] > 0 {
				return
			}
			for _, in := range v.owned(owner) {
				if held := v.heldDomain(in, key); held == value || held == unknownDomain {
					return
				}
			}
			offered = append(offered, d)
		}
		if len(offered) > 0 {
			missing = 1
		}
		if rules := t.Placement.Topology; len(rules) > 0 {
			if v.incomplete {
				return
			}
			counts := v.topologyCounts(owner, rules)
			labels := NodeLabels(empty)
			for _, rule := range rules {
				// The hypothetical node's name isn't the one that will join.
				if rule.Key == "name" {
					return
				}
				d := domainValue{rule.Key, labels[rule.Key]}
				missing = min(missing, counts.room(rule, d.value)-claimed[owner].used[d])
				offered = append(offered, d)
			}
		}
		if len(offered) > 0 {
			domains[owner] = offered
		}
		for range missing {
			ts, owners = append(ts, t), append(owners, owner)
		}
	}
	for _, name := range v.serviceOrder() {
		s := v.Services[name]
		if s.Spec.Every || !unplaced(s.Status.Message) {
			continue
		}
		missing := s.Spec.ReplicaCount()
		for _, in := range v.owned(s.Ref()) {
			n := v.Nodes[in.Spec.Node]
			if live(in) && !(s.Spec.MinAvailable > 0 && !s.Spec.Stable && n != nil && n.Spec.Drain) {
				missing--
			}
		}
		add(s.Ref(), &s.Spec.Template, missing)
	}
	for _, name := range sorted(v.Jobs) {
		j := v.Jobs[name]
		if !j.Spec.Every && !j.Status.Done() && unplaced(j.Status.Message) {
			add(j.Ref(), &j.Spec.Template, 1)
		}
	}
	if len(ts) == 0 {
		return 0
	}
	type box struct {
		held
		owners map[string]int
	}
	var boxes []*box
	for i, t := range ts {
		room := func(b *box) bool {
			if (t.Placement.Spread == "node" || slices.Contains(t.Placement.DomainKeys(), "name")) && b.owners[owners[i]] > 0 {
				return false
			}
			if b.resourceFit(empty, t.Resources) != "" {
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
			into = &box{held: held{ports: map[int]bool{}}, owners: map[string]int{}}
			boxes = append(boxes, into)
		}
		into.reserve(t.Resources)
		into.owners[owners[i]]++
		for _, port := range t.Ports {
			if port.Port > 0 {
				into.ports[port.Port] = true
			}
		}
	}
	// Only claim work this Pool can actually cover, including boots in flight.
	for _, b := range boxes[:min(capacity, len(boxes))] {
		for owner, copies := range b.owners {
			c := claimed[owner]
			c.replicas += copies
			if offered := domains[owner]; len(offered) != 0 {
				if c.used == nil {
					c.used = map[domainValue]int{}
				}
				for _, d := range offered {
					c.used[d] += copies
				}
			}
			claimed[owner] = c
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
		Disk: p.Spec.Node.Disk, IOPS: p.Spec.Node.IOPS,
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
