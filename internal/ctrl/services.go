package ctrl

import (
	"bytes"
	"encoding/json"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Service priority is a pass order, not a change to instance templates.
// Pool packing and recovery must account for claims in the same order.
func (v *View) serviceOrder() []string {
	names := sorted(v.Services)
	for _, name := range names {
		if servicePriority(v.Services[name]) != 0 {
			slices.SortStableFunc(names, func(a, b string) int {
				return servicePriority(v.Services[b]) - servicePriority(v.Services[a])
			})
			break
		}
	}
	return names
}

func servicePriority(s *spec.Service) int {
	switch s.Spec.PriorityClass {
	case "high":
		return 1
	case "low":
		return -1
	}
	return 0
}

func services(v *View) (candidates []*spec.Service) {
	for _, name := range v.serviceOrder() {
		s := v.Services[name]
		before := s.Status
		if before.MovingFrom != "" && (before.Generation != s.Generation || s.Spec.Rebalance == nil) {
			s.Status.MovingFrom, s.Status.Moving = "", ""
		}
		s.Status.Recovering = pendingRecovery(s)
		var msg string
		switch {
		case s.Spec.Every:
			msg = v.every(s)
		case s.Spec.Stable:
			msg = v.stable(s)
		default:
			msg = v.replicas(s)
		}
		if b := v.budgets[s.Ref()]; b != nil && b.blocked != "" {
			if msg != "" {
				msg += "; "
			}
			msg += b.blocked
		}
		v.serviceStatus(s, before, msg)
		if s.Spec.Rebalance != nil && spec.RolloutReady(s) && s.Status.Moving == "" && v.Now.Sub(s.Status.Moved) >= moveEvery {
			candidates = append(candidates, s)
		}
	}
	return candidates
}

func (v *View) serviceStatus(s *spec.Service, before spec.ServiceStatus, msg string) {
	_, _, minReady := s.Spec.RolloutPolicy()
	st := spec.ServiceStatus{Guard: s.Status.Guard, Generation: s.Generation, Message: msg,
		Moving: s.Status.Moving, MovingFrom: s.Status.MovingFrom, Moved: s.Status.Moved}
	st.Recovering = s.Status.Recovering
	for _, in := range v.owned(s.Ref()) {
		if !live(in) {
			continue
		}
		st.Replicas++
		if v.ready(in, minReady) {
			st.Ready++
		}
		if v.current(in, s) {
			st.Updated++
		}
	}
	if st != before {
		s.Status = st
		save(v, s)
	}
}

// Only a lost assignment of this Service and template opens the reserve.
// A deleted Service's instances can outlive its name.
func (v *View) recoverable(s *spec.Service, in *spec.Instance) bool {
	return s != nil && !s.Spec.Stable && !s.Spec.Every && in.Spec.Ordinal == nil &&
		s.UID != 0 && in.UID >= s.UID && v.current(in, s)
}

func pendingRecovery(s *spec.Service) int {
	if s.Status.Generation != s.Generation || s.Spec.Stable || s.Spec.Every {
		return 0
	}
	return s.Status.Recovering
}

// replicas keeps Replicas instances anywhere, rolling a new generation
// in with surge and unavailable like a Kubernetes Deployment.
func (v *View) replicas(s *spec.Service) string {
	if len(s.Spec.Placement.Topology) > 0 {
		s.Status.Moving = ""
		if v.incomplete {
			return "waiting for complete topology inventory"
		}
	}
	n := s.Spec.ReplicaCount()
	surge, unavailable, minReady := s.Spec.RolloutPolicy()
	var cur, old []*spec.Instance
	mine := v.owned(s.Ref())
	for _, in := range mine {
		if !live(in) {
			continue
		}
		// A drain held at the floor needs a surge replacement too.
		if v.current(in, s) && !(s.Spec.MinAvailable > 0 && v.Nodes[in.Spec.Node].Spec.Drain) {
			if cur == nil {
				cur = make([]*spec.Instance, 0, len(mine)+1)
			}
			cur = append(cur, in)
		} else {
			old = append(old, in)
		}
	}
	// Never use the reserve for a surge or an older, unrelated deficit.
	// Persist any unfilled replacements across retries and leader changes.
	s.Status.Recovering = min(max(0, n-len(cur)-len(old)), s.Status.Recovering+v.losses[s.Name])
	if s.Status.Recovering > 0 && v.losses[s.Name] > 0 {
		// A racing heartbeat must not leave a recovery count behind if
		// the corresponding loss failed its version check.
		v.Atomic, v.CheckPlacementIndex = true, true
	}
	if s.Status.MovingFrom != "" {
		// Only the resource pass may retire the selected copy. A loss or
		// drain during the surge gives control back to ordinary replacement.
		if len(old) == 0 && len(cur) == n+1 && slices.Contains(cur, v.Instances[s.Status.MovingFrom]) && slices.Contains(cur, v.Instances[s.Status.Moving]) {
			v.finishResourceMove(s, minReady)
			return ""
		}
		s.Status.MovingFrom, s.Status.Moving = "", ""
	}
	msg := ""
	// Start new instances while there's room under replicas + surge.
	for len(cur) < n && len(cur)+len(old) < n+surge {
		recovery := s.Status.Recovering > 0
		if recovery && v.incomplete {
			return "waiting for complete recovery inventory"
		}
		in, why := v.start(s, recovery)
		if in == nil {
			msg = why
			break
		}
		if recovery {
			s.Status.Recovering--
			v.Atomic, v.CheckPlacementIndex = true, true
		}
		cur = append(cur, in)
	}
	// Old instances that aren't ready go first: they hold nothing up.
	readyCount := 0
	for _, list := range [2][]*spec.Instance{cur, old} {
		for _, in := range list {
			if v.ready(in, minReady) {
				readyCount++
			}
		}
	}
	sortForStop(v, old, minReady, s.Spec.Placement.Prefer)
	for len(old) > 0 {
		v.pickTopologyStop(s, old, minReady)
		in := old[0]
		ready := v.ready(in, minReady)
		if ready && readyCount-1 < n-unavailable {
			break
		}
		if !v.disrupt(in, replaced(s)) {
			break
		}
		if ready {
			readyCount--
		}
		old = old[1:]
	}
	// Nowhere to surge to: the instances being replaced hold the static
	// port, or the one-per-node spread, on every node that fits. One of
	// them makes room, in place, once the rest are ready.
	if msg != "" && len(cur) < n && v.atRest(s, minReady) {
		if i := v.inTheWay(s, old); i >= 0 && v.disrupt(old[i], replaced(s)) {
			old = append(old[:i:i], old[i+1:]...)
			msg = ""
		}
	}
	if len(old) == 0 && msg == "" && len(s.Spec.Placement.Topology) == 0 {
		in := v.moveToPreferred(s, cur, n, minReady)
		if in == nil && len(cur) == n && s.Spec.Rebalance == nil {
			in = v.rebalance(s, cur, minReady)
		}
		if in != nil {
			cur = append(cur, in)
		}
	}
	// Scaled down, with nothing to roll: stop the extras, though not while
	// one moving to another node is still getting ready.
	if len(old) == 0 && len(cur) > n {
		if mv := v.Instances[s.Status.Moving]; mv != nil && live(mv) && !v.ready(mv, minReady) {
			return msg
		}
		reason := "scaled down"
		if s.Spec.MinAvailable > 0 && s.Status.Moving != "" {
			reason = "moved"
		}
		sortForStop(v, cur, minReady, s.Spec.Placement.Prefer)
		for i := 0; i < len(cur)-n; i++ {
			v.pickTopologyStop(s, cur[i:], minReady)
			in := cur[i]
			if !v.disrupt(in, reason) {
				return msg
			}
		}
		s.Status.Moving = ""
	}
	return msg
}

// atRest is nothing of s starting or on its way out on a node that
// answers: every instance there is ready.
func (v *View) atRest(s *spec.Service, minReady time.Duration) bool {
	for _, in := range v.owned(s.Ref()) {
		if !running(in) || v.ready(in, minReady) {
			continue
		}
		if nd := v.Nodes[in.Spec.Node]; nd != nil && nd.Status.Ready {
			return false
		}
	}
	return true
}

// inTheWay is the first of old without which a new instance of s has a
// node to go to, or -1.
func (v *View) inTheWay(s *spec.Service, old []*spec.Instance) int {
	for i, in := range old {
		delete(v.Instances, in.Name)
		node, _, _ := v.place(s.Ref(), &s.Spec.Template)
		v.Instances[in.Name] = in
		if node != "" {
			// The stop makes room for a later placement. Check the
			// destination even when we aren't assigning it this tick.
			v.pinPlacement(node, &s.Spec.Template)
			return i
		}
	}
	return -1
}

// Moves to a preferred node wait until it's been ready this long, and
// come at most once per moveEvery unless a preferred node came back.
const (
	moveSettle = 5 * time.Minute
	moveEvery  = time.Hour
)

// moveToPreferred starts one extra instance of s on a preferred node when
// all n are ready and one of them runs elsewhere: placement never moves a
// running instance, so when a preferred node comes back (a spot machine
// after a preemption) nothing would go back to it. The extra one takes
// over by surge, and the stop order picks the one off the preferred
// nodes.
func (v *View) moveToPreferred(s *spec.Service, cur []*spec.Instance, n int, minReady time.Duration) *spec.Instance {
	prefer := s.Spec.Placement.Prefer
	if len(prefer) == 0 || len(cur) != n {
		if mv := v.Instances[s.Status.Moving]; mv == nil || !live(mv) {
			s.Status.Moving = ""
		}
		return nil
	}
	if mv := v.Instances[s.Status.Moving]; mv != nil && live(mv) {
		return nil
	}
	s.Status.Moving = ""
	off := false
	for _, in := range cur {
		if !v.ready(in, minReady) {
			return nil
		}
		if nd := v.Nodes[in.Spec.Node]; nd == nil || !prefer.Matches(NodeLabels(nd)) {
			off = true
		}
	}
	if !off {
		return nil
	}
	node, ports, _ := v.place(s.Ref(), &s.Spec.Template)
	nd := v.Nodes[node]
	if nd == nil || !prefer.Matches(NodeLabels(nd)) || v.Now.Sub(nd.Status.Since) < moveSettle {
		return nil
	}
	if v.Now.Sub(s.Status.Moved) < moveEvery && !nd.Status.Since.After(s.Status.Moved) {
		return nil
	}
	in := v.newInstance(spec.KindService, s.Name, s.Generation, s.Labels, &s.Spec.Template, node, ports, "")
	save(v, in)
	s.Status.Moving, s.Status.Moved = in.Name, v.Now
	return in
}

// A load move must stay in the same preference tier and never undo
// a matching affinity. A preferred node's return is handled separately.
func (v *View) movePreference(p *spec.Placement) func(string, string) bool {
	preferred := func(name string) bool {
		n := v.Nodes[name]
		return len(p.Prefer) > 0 && n != nil && p.Prefer.Matches(NodeLabels(n))
	}
	a := p.Affinity
	var neighbors map[string]bool
	if a != nil {
		neighbors = map[string]bool{}
		for _, in := range v.owned(spec.KindService + "/" + a.Service) {
			if live(in) {
				neighbors[in.Spec.Node] = true
			}
		}
	}
	return func(from, to string) bool {
		return preferred(from) == preferred(to) && (a == nil || neighbors[from] != (a.Mode == "near") || neighbors[to] == neighbors[from])
	}
}

// rebalance starts one extra instance of s where it evens the nodes out,
// as moveToPreferred does for a preferred node: the extra one takes over
// by surge, and the stop order picks the one it relieves. It goes to a
// node with two fewer of the service's instances than the one it
// relieves, or one fewer and two fewer services' instances in all, that's
// been ready for moveSettle and is as preferred. Each such move leaves the
// spread strictly more even, so they come to an end. It moves only while
// the cluster is quiet (no instance written yet this pass, no other move
// under way), so what it counts is true and moves come one at a time, and
// never a service with volumes, whose data stays on its node, or with
// surge 0, which can't run one extra.
func (v *View) rebalance(s *spec.Service, cur []*spec.Instance, minReady time.Duration) *spec.Instance {
	t := &s.Spec.Template
	if surge, _, _ := s.Spec.RolloutPolicy(); surge < 1 || len(t.Volumes) > 0 || len(cur) == 0 || v.wrote > 0 {
		return nil
	}
	for _, in := range cur {
		if !v.ready(in, minReady) {
			return nil
		}
	}
	b := v.balance()
	if b.moving {
		return nil
	}
	sib := make(map[string]int, len(cur))
	for _, in := range cur {
		sib[in.Spec.Node]++
	}
	allowed := v.movePreference(&t.Placement)
	// From where a stop would take one.
	first := slices.Clone(cur)
	sortForStop(v, first, minReady, t.Placement.Prefer)
	from := first[0].Spec.Node
	to, toSib, toLoad := "", 0, 0
	for _, name := range sorted(v.Nodes) {
		n, sn, ln := v.Nodes[name], sib[name], b.load[name]
		if v.TenantWorkers[name] != v.TenantOwners[s.Ref()] || name == from || !allowed(from, name) || v.Now.Sub(n.Status.Since) < moveSettle ||
			sn > 0 && s.Spec.Placement.Spread == "node" {
			continue
		}
		if d := sib[from] - sn; d < 1 || d == 1 && b.load[from]-ln < 2 {
			continue
		}
		if to != "" && (sn > toSib || sn == toSib && ln >= toLoad) {
			continue
		}
		if v.fitsBeside(n, t, func() *held {
			if h := b.on[name]; h != nil {
				return h
			}
			return &held{}
		}) != "" {
			continue
		}
		to, toSib, toLoad = name, sn, ln
	}
	if to == "" {
		return nil
	}
	in := v.newInstance(spec.KindService, s.Name, s.Generation, s.Labels, t, to, v.ports(to, t), "")
	save(v, in)
	s.Status.Moving = in.Name
	return in
}

// balance is what rebalance reads, once a pass: whether a move is under
// way, what each node's instances hold, and how many instances of
// services each runs. Jobs' instances come and go, so they don't count.
type balance struct {
	moving bool
	on     map[string]*held
	load   map[string]int
}

func (v *View) balance() *balance {
	if v.bal != nil {
		return v.bal
	}
	b := &balance{}
	v.bal = b
	for _, s := range v.Services {
		if mv := v.Instances[s.Status.Moving]; mv != nil && live(mv) {
			b.moving = true
			return b
		}
	}
	b.on, b.load = map[string]*held{}, map[string]int{}
	for _, in := range v.Instances {
		h := b.on[in.Spec.Node]
		if h == nil {
			h = &held{}
			b.on[in.Spec.Node] = h
		}
		h.add(in, "")
		if live(in) && strings.HasPrefix(in.Owner, spec.KindService+"/") {
			b.load[in.Spec.Node]++
		}
	}
	return b
}

// Among equally ready copies, retire one from the fullest domains. Recount
// after each stop, preserving sortForStop's order on ties. Multiple rules can
// conflict; this is a preference, never a reason to block a scale-down.
func (v *View) pickTopologyStop(s *spec.Service, ins []*spec.Instance, minReady time.Duration) {
	rules := s.Spec.Placement.Topology
	if len(rules) == 0 || len(ins) < 2 {
		return
	}
	counts := v.topologyCounts(s.Ref(), rules)
	ready := v.ready(ins[0], minReady)
	best, score := 0, -1
	for i, in := range ins {
		if v.ready(in, minReady) != ready {
			break
		}
		n := v.Nodes[in.Spec.Node]
		if n == nil {
			continue
		}
		labels := NodeLabels(n)
		total := 0
		for _, rule := range rules {
			value := labels[rule.Key]
			if !slices.Contains(rule.Values, value) {
				total += len(v.Instances) + 1
				continue
			}
			total += counts.all[domainValue{rule.Key, value}]
		}
		if total > score {
			best, score = i, total
		}
	}
	in := ins[best]
	copy(ins[1:best+1], ins[:best])
	ins[0] = in
}

// sortForStop orders instances of one owner by how little stopping them
// costs: not ready, then off the preferred nodes, then where most of the
// owner's run, then on the node running the most instances of services,
// then newest.
func sortForStop(v *View, ins []*spec.Instance, minReady time.Duration, prefer spec.Selector) {
	if len(ins) < 2 {
		return
	}
	off := func(in *spec.Instance) bool {
		if len(prefer) == 0 {
			return false
		}
		nd := v.Nodes[in.Spec.Node]
		return nd == nil || !prefer.Matches(NodeLabels(nd))
	}
	sib, load := map[string]int{}, map[string]int{}
	for _, in := range v.Instances {
		if !live(in) {
			continue
		}
		if in.Owner == ins[0].Owner {
			sib[in.Spec.Node]++
		}
		if strings.HasPrefix(in.Owner, spec.KindService+"/") {
			load[in.Spec.Node]++
		}
	}
	sort.SliceStable(ins, func(i, j int) bool {
		ri, rj := v.ready(ins[i], minReady), v.ready(ins[j], minReady)
		if ri != rj {
			return !ri
		}
		if oi, oj := off(ins[i]), off(ins[j]); oi != oj {
			return oi
		}
		if si, sj := sib[ins[i].Spec.Node], sib[ins[j].Spec.Node]; si != sj {
			return si > sj
		}
		if li, lj := load[ins[i].Spec.Node], load[ins[j].Spec.Node]; li != lj {
			return li > lj
		}
		return ins[i].Created.After(ins[j].Created)
	})
}

func (v *View) start(s *spec.Service, recovery bool) (*spec.Instance, string) {
	node, ports, why := v.rankPlacement(s.Ref(), &s.Spec.Template, nil, recovery, nil)
	if node == "" {
		return nil, why
	}
	in := v.newInstance(spec.KindService, s.Name, s.Generation, s.Labels, &s.Spec.Template, node, ports, "")
	save(v, in)
	return in, ""
}

// every keeps one instance on each node that fits. A new generation
// replaces in place, node by node, since static ports can't overlap.
func (v *View) every(s *spec.Service) string {
	byNode := map[string][]*spec.Instance{}
	for _, in := range v.owned(s.Ref()) {
		if running(in) {
			byNode[in.Spec.Node] = append(byNode[in.Spec.Node], in)
		}
	}
	_, unavailable, minReady := s.Spec.RolloutPolicy()
	unavailable = max(unavailable, 1)
	// busy nodes are mid-replacement: stopping, or not ready yet.
	busy := 0
	for _, ins := range byNode {
		for _, in := range ins {
			if in.Spec.Desired == spec.DesiredStop || !v.ready(in, minReady) {
				busy++
				break
			}
		}
	}
	msg := ""
	for _, name := range sorted(v.Nodes) {
		n := v.Nodes[name]
		ins := byNode[name]
		eligible := v.TenantWorkers[name] == v.TenantOwners[s.Ref()] && schedulable(n) &&
			(len(s.Spec.Placement.Nodes) == 0 || s.Spec.Placement.Nodes.Matches(NodeLabels(n)))
		if !eligible {
			for _, in := range ins {
				if n.Status.Ready {
					v.stop(in, "node no longer eligible")
				}
			}
			continue
		}
		if len(ins) == 0 {
			// Check the rest of fits (runtimes, volumes, ports) against
			// this node alone.
			if why := v.fits(n, &s.Spec.Template); why != "" {
				msg = name + ": " + why
				continue
			}
			in := v.newInstance(spec.KindService, s.Name, s.Generation, s.Labels, &s.Spec.Template, name, v.ports(name, &s.Spec.Template), "")
			save(v, in)
			busy++
			continue
		}
		for _, in := range ins {
			if in.Spec.Desired != spec.DesiredRun || v.current(in, s) {
				continue
			}
			if v.ready(in, minReady) {
				if busy >= unavailable {
					continue
				}
				busy++
			}
			v.stop(in, replaced(s))
		}
	}
	return msg
}

// stable keeps instances name-0 to name-(Replicas-1). Each stays on the
// node it was first placed on: a down node leaves it lost until the node
// is back. Updates stop the old instance before starting the new spec
// under the same name on the same node.
func (v *View) stable(s *spec.Service) string {
	n := s.Spec.ReplicaCount()
	_, unavailable, minReady := s.Spec.RolloutPolicy()
	unavailable = max(unavailable, 1)
	byName := map[string]*spec.Instance{}
	for _, in := range v.owned(s.Ref()) {
		byName[in.Name] = in
	}
	msg := ""
	// Missing ordinals, or ones that finished, start (again).
	down := 0
	for i := range n {
		name := s.Name + "-" + strconv.Itoa(i)
		in := byName[name]
		switch {
		case in == nil:
			node, ports, why := v.place(s.Ref(), &s.Spec.Template)
			if node == "" {
				msg = why
				down++
				continue
			}
			in = v.newInstance(spec.KindService, s.Name, s.Generation, s.Labels, &s.Spec.Template, node, ports, name)
			ord := i
			in.Spec.Ordinal = &ord
			save(v, in)
			down++
		case in.Status.Phase == spec.PhaseLost:
			down++ // waits for its node
			// Asked to stop (a drain, a roll) as its node went away, so
			// nobody stopped it and nobody will say it has: with the
			// node back it runs again as it was.
			if in.Spec.Desired == spec.DesiredStop && v.takesBack(in.Spec.Node) {
				in.Spec.Desired, in.Spec.Reason = spec.DesiredRun, ""
				save(v, in)
			}
		case in.Status.Terminal() || in.Spec.Desired == spec.DesiredStop:
			if running(in) {
				down++
				continue // still stopping
			}
			// Finished: run it again, in place, at the current
			// generation.
			if !v.takesBack(in.Spec.Node) {
				if node := v.Nodes[in.Spec.Node]; node != nil && node.Spec.Drain {
					msg = "node " + in.Spec.Node + " is draining"
				}
				down++
				continue
			}
			in.Spec.Generation, in.Spec.Template, in.Spec.Desired, in.Spec.Reason = s.Generation, s.Spec.Template, spec.DesiredRun, ""
			in.Status = spec.InstanceStatus{Phase: spec.PhasePending}
			save(v, in)
			down++
		case !v.ready(in, minReady):
			down++
			// A bad rollout may never pass its probe. Stopping it on
			// rollback costs nothing more: it's already counted down.
			if !v.current(in, s) {
				v.disrupt(in, replaced(s))
			}
		}
	}
	// Roll ready ordinals highest first, while few enough are down.
	for i := n - 1; i >= 0 && down < unavailable; i-- {
		in := byName[s.Name+"-"+strconv.Itoa(i)]
		if in == nil || !live(in) || v.current(in, s) || !v.ready(in, minReady) {
			continue
		}
		if !v.disrupt(in, replaced(s)) {
			break
		}
		down++
	}
	// Ordinals past Replicas stop, then go.
	for _, in := range byName {
		if in.Spec.Ordinal != nil && *in.Spec.Ordinal >= n {
			if running(in) {
				v.stop(in, "scaled down")
			} else {
				remove(v, in, v.Instances)
			}
		}
	}
	return msg
}

// takesBack is a node a stable instance of its own can start on again:
// there, answering, and not being drained. A cordon only keeps new work
// off.
func (v *View) takesBack(node string) bool {
	n := v.Nodes[node]
	if n == nil || !n.Status.Ready || n.Spec.Drain || n.Status.RecoveryOnly || n.Status.WorkspaceRun != "" || v.workerBlock(n) != "" {
		return false
	}
	if _, worker := v.WorkerGrants[node]; worker {
		v.pinNode(node)
	}
	return true
}

// current is an instance running the service's template now. Changing
// only replicas or the rollout doesn't make instances old.
// The answer for an instance of another generation is kept with the
// cache: a service scaled since its instances started would otherwise have
// every one of them put into JSON on every pass.
func (v *View) current(in *spec.Instance, s *spec.Service) bool {
	if !s.PreviewUntil.IsZero() || in.Spec.PreviewUID != 0 {
		return !s.PreviewUntil.IsZero() && in.Spec.PreviewUID == s.UID && s.UID != 0
	}
	if in.Spec.Generation == s.Generation {
		return true
	}
	c := v.cache
	if c == nil {
		return sameTemplate(in, s)
	}
	k := sameKey{in, s}
	same, ok := c.same[k]
	if !ok {
		if c.same == nil {
			c.same = map[sameKey]bool{}
		}
		same = sameTemplate(in, s)
		c.same[k] = same
	}
	return same
}

func sameTemplate(in *spec.Instance, s *spec.Service) bool {
	a, _ := json.Marshal(in.Spec.Template)
	b, _ := json.Marshal(s.Spec.Template)
	return bytes.Equal(a, b)
}

func replaced(s *spec.Service) string {
	return "replaced by generation " + strconv.FormatUint(s.Generation, 10)
}
