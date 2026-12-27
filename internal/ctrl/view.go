// Package ctrl holds the controllers: each looks at the cluster's objects
// and returns the writes that move it toward what the specs ask for.
// They're pure: time, heartbeats and IDs come in through the View, and
// nothing here does I/O, so a test can drive them tick by tick.
package ctrl

import (
	"encoding/json"
	"sort"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// View is the cluster as one tick of the controllers sees it. Controllers
// change it as they write, so later ones see what earlier ones did.
type View struct {
	Now  time.Time
	Seen map[string]time.Time // last heartbeat of each node, on this leader
	// TTL is how long a node may be silent before it's down (30s).
	TTL time.Duration
	// GCAge is how long finished instances of services stay (15m).
	GCAge time.Duration
	// NodeGC is how long a down node stays before it's forgotten (24h).
	NodeGC time.Duration
	NewID  func() string
	// Leader is the leading server's address: a pool never picks its node to
	// remove.
	Leader       string
	LeaderSince  time.Time         // heartbeats seeded at election don't prove liveness
	LeaderTerm   uint64            // pin decisions to the term that supplied Seen
	BeatVersions map[string]uint64 // versions confirmed by heartbeats in this term
	// The leader supplies a recent response from every voter before maintenance.
	HealthyVoters int
	// Atomic couples dependent writes, including maintenance and preview cleanup.
	Atomic bool
	// WorkerGrants has one entry per ready expiring worker, even without a key.
	WorkerGrants map[string]WorkerGrant
	// PlacementNodes pins Node versions for pressure, storage, worker and reserve checks.
	PlacementNodes map[string]uint64
	// DisruptionServices pins budgets and preview lifetimes against preemption and early cleanup.
	DisruptionServices map[string]uint64
	// Check the whole placement view for competing writes before committing
	// a resource move, loss replacement or topology spread decision.
	Index               uint64
	CheckPlacementIndex bool
	ExpiredNodes        []string // recheck late heartbeats before committing a recovery
	incomplete          bool

	// Tenant membership is server policy, independent of advertised labels.
	TenantOwners, TenantWorkers map[string]string

	Services  map[string]*spec.Service
	Routes    map[string]*spec.Route
	Jobs      map[string]*spec.Job
	Schedules map[string]*spec.Schedule
	Nodes     map[string]*spec.Node
	Instances map[string]*spec.Instance
	Pools     map[string]*spec.Pool
	Workflows map[string]*spec.Workflow
	Runs      map[string]*spec.WorkflowRun

	w writer
	// byOwner is Instances by owner, each list sorted by name; nil until
	// owned asks, and again whenever an instance comes or goes.
	byOwner map[string][]*spec.Instance
	names   []string // of Instances, sorted; nil like byOwner
	cache   *Cache
	// wrote counts the instances written this pass, and bal is what
	// rebalance reads, made the first time it asks.
	wrote   int
	bal     *balance
	budgets map[string]*budget // by Service ref, rebuilt after heartbeat checks
	losses  map[string]int     // newly lost replicas by Service, only with a reserve
}

// WorkerGrant keeps credentials out of the controller and replicated state.
type WorkerGrant struct {
	Expires   time.Time // zero when the leader has no matching key
	Confirmed bool      // this worker used the key for its last heartbeat
	Revision  uint64    // leader-local key file revision at placement
}

// Load decodes the store's objects into a view. Objects that don't decode
// are skipped and returned as errors.
func Load(st *store.Store) (*View, []error) { return new(Cache).Load(st) }

// Cache keeps what Load decoded from one pass to the next, so a pass over
// a cluster at rest decodes nothing: the store replaces an object on every
// write and never changes one in place, so the same stored object is the
// same decoded one. Run takes out what it wrote, which it changed in the
// view first. One goroutine at a time.
type Cache struct {
	m     map[cacheKey]cached
	sizes [8]int // how many of each kind the last pass had
	// same is whether an instance of another generation has its
	// service's template (current), by the decoded two: they're made
	// again when either is written, and a template isn't changed in place
	// without its generation.
	same map[sameKey]bool
}

type sameKey struct {
	in *spec.Instance
	s  *spec.Service
}

type cacheKey struct{ kind, name string }

type cached struct {
	from  *spec.Object
	typed any
}

// Load is Load that decodes only what changed since this cache's last one.
func (c *Cache) Load(st *store.Store) (*View, []error) {
	n := &c.sizes
	v := &View{Services: make(map[string]*spec.Service, n[0]), Jobs: make(map[string]*spec.Job, n[1]), Schedules: make(map[string]*spec.Schedule, n[2]),
		Nodes: make(map[string]*spec.Node, n[3]), Instances: make(map[string]*spec.Instance, n[4]), Pools: make(map[string]*spec.Pool, n[5]),
		Workflows: make(map[string]*spec.Workflow, n[6]), Runs: make(map[string]*spec.WorkflowRun, n[7]), cache: c}
	next := make(map[cacheKey]cached, len(c.m))
	var errs []error
	// Don't split an atomic batch across a placement or an ownership check.
	objects, index := st.ListKinds(spec.KindRoute, spec.KindService, spec.KindJob, spec.KindSchedule,
		spec.KindNode, spec.KindInstance, spec.KindPool, spec.KindWorkflow, spec.KindRun)
	load := func(kind string, f func(*spec.Object) error) {
		for _, o := range objects[kind] {
			if err := f(o); err != nil {
				errs = append(errs, err)
			}
		}
	}
	v.Routes = make(map[string]*spec.Route)
	load(spec.KindRoute, func(o *spec.Object) error { return into(c, next, v.Routes, o) })
	load(spec.KindService, func(o *spec.Object) error { return into(c, next, v.Services, o) })
	load(spec.KindJob, func(o *spec.Object) error { return into(c, next, v.Jobs, o) })
	load(spec.KindSchedule, func(o *spec.Object) error { return into(c, next, v.Schedules, o) })
	load(spec.KindNode, func(o *spec.Object) error { return into(c, next, v.Nodes, o) })
	// The store lists by name: the instances' names come sorted for free.
	names := make([]string, 0, len(c.m))
	load(spec.KindInstance, func(o *spec.Object) error {
		err := into(c, next, v.Instances, o)
		if err == nil {
			names = append(names, o.Name)
		}
		return err
	})
	v.names = names
	load(spec.KindPool, func(o *spec.Object) error { return into(c, next, v.Pools, o) })
	load(spec.KindWorkflow, func(o *spec.Object) error { return into(c, next, v.Workflows, o) })
	load(spec.KindRun, func(o *spec.Object) error { return into(c, next, v.Runs, o) })
	v.Index, v.incomplete = index, len(errs) != 0
	c.m = next
	if len(c.same) > 2*len(v.Instances)+64 {
		c.same = nil // mostly of instances and services since replaced
	}
	*n = [8]int{len(v.Services), len(v.Jobs), len(v.Schedules), len(v.Nodes), len(v.Instances), len(v.Pools), len(v.Workflows), len(v.Runs)}
	return v, errs
}

func into[S, T any](c *Cache, next map[cacheKey]cached, m map[string]*spec.Typed[S, T], o *spec.Object) error {
	ref := cacheKey{o.Kind, o.Name}
	if e := c.m[ref]; e.from == o {
		if t, ok := e.typed.(*spec.Typed[S, T]); ok {
			m[o.Name], next[ref] = t, e
			return nil
		}
	}
	t, err := spec.Decode[S, T](o)
	if err != nil {
		return err
	}
	m[o.Name], next[ref] = t, cached{o, t}
	return nil
}

func (v *View) defaults() {
	if v.TTL == 0 {
		v.TTL = 30 * time.Second
	}
	if v.GCAge == 0 {
		v.GCAge = 15 * time.Minute
	}
	if v.NodeGC == 0 {
		v.NodeGC = 24 * time.Hour
	}
	if v.Seen == nil {
		v.Seen = map[string]time.Time{}
	}
	if v.NewID == nil {
		n := 0
		v.NewID = func() string { n++; return hex5(n) }
	}
	if v.Services == nil {
		v.Services = map[string]*spec.Service{}
	}
	if v.Jobs == nil {
		v.Jobs = map[string]*spec.Job{}
	}
	if v.Schedules == nil {
		v.Schedules = map[string]*spec.Schedule{}
	}
	if v.Nodes == nil {
		v.Nodes = map[string]*spec.Node{}
	}
	if v.Instances == nil {
		v.Instances = map[string]*spec.Instance{}
	}
	if v.Pools == nil {
		v.Pools = map[string]*spec.Pool{}
	}
	if v.Workflows == nil {
		v.Workflows = map[string]*spec.Workflow{}
	}
	if v.Runs == nil {
		v.Runs = map[string]*spec.WorkflowRun{}
	}
}

func hex5(n int) string {
	const digits = "0123456789abcdef"
	b := make([]byte, 5)
	for i := 4; i >= 0; i-- {
		b[i] = digits[n%16]
		n /= 16
	}
	return string(b)
}

// ObserveRollout samples a loaded view before Run can place, stop or move
// instances. A node's committed readiness counts, not a proposed eviction.
func (v *View) ObserveRollout(s *spec.Service) (spec.ServiceStatus, *store.RolloutRead) {
	st := spec.ServiceStatus{Generation: s.Generation, Guard: s.Status.Guard, Moving: s.Status.Moving, MovingFrom: s.Status.MovingFrom, Moved: s.Status.Moved}
	st.Recovering = pendingRecovery(s)
	read := &store.RolloutRead{Instances: make(map[string]uint64), Nodes: make(map[string]uint64)}
	_, _, minReady := s.Spec.RolloutPolicy()
	for _, in := range v.owned(s.Ref()) {
		read.Instances[in.Name] = in.Version
		if !live(in) {
			continue
		}
		st.Replicas++
		if v.current(in, s) {
			st.Updated++
		}
		n := v.Nodes[in.Spec.Node]
		if n == nil {
			read.Nodes[in.Spec.Node] = 0
			continue
		}
		read.Nodes[in.Spec.Node] = n.Version
		if n.Status.Ready && v.ready(in, minReady) {
			st.Ready++
		}
	}
	return st, read
}

// Run runs every controller once and returns the writes, each
// conditional on the version it was read at.
func Run(v *View) []store.Op {
	v.defaults()
	v.Atomic = false
	v.PlacementNodes = nil
	v.CheckPlacementIndex = false
	v.ExpiredNodes = nil
	v.losses = nil
	v.DisruptionServices = nil
	v.w = writer{at: map[string]int{}}
	v.byOwner, v.wrote, v.bal = nil, 0, nil
	if !v.namesHold() {
		v.names = nil
	}
	expirePreviews(v)
	nodes(v)
	candidates := services(v)
	jobs(v)
	schedules(v)
	workflows(v)
	runs(v)
	pools(v)
	gc(v)
	// Don't spend capacity on a voluntary move ahead of pending work.
	if len(candidates) != 0 && len(v.w.ops) == 0 && !v.incomplete {
		v.rebalanceResources(candidates)
	}
	if v.cache != nil {
		// What was written was changed here first, and its write may
		// not land: the next pass reads it again.
		for ref := range v.w.at {
			kind, name, _ := strings.Cut(ref, "/")
			delete(v.cache.m, cacheKey{kind, name})
		}
	}
	return v.w.ops
}

// writer collects one op per object: a later write to the same object
// replaces the earlier one, keeping its version condition.
type writer struct {
	ops []store.Op
	at  map[string]int // ref: index in ops
}

func (w *writer) add(ref string, op store.Op) {
	if i, ok := w.at[ref]; ok {
		op.If = w.ops[i].If
		w.ops[i] = op
		return
	}
	w.at[ref] = len(w.ops)
	w.ops = append(w.ops, op)
}

func save[S, T any](v *View, t *spec.Typed[S, T]) {
	o := t.Object()
	if o.Status == nil {
		o.Status = json.RawMessage("{}")
	}
	if o.Kind == spec.KindInstance {
		v.wrote++
	}
	v.w.add(o.Ref(), store.Put(o).IfVersion(t.Version))
}

func remove[S, T any](v *View, t *spec.Typed[S, T], m map[string]*spec.Typed[S, T]) {
	delete(m, t.Name)
	if t.Kind == spec.KindInstance {
		v.byOwner, v.names = nil, nil
		v.wrote++
	}
	v.w.add(t.Ref(), store.Delete(t.Kind, t.Name).IfVersion(t.Version))
}

func sorted[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// namesHold is whether names, sorted when they were made, are still the
// instances' names: as many, and each of them one.
func (v *View) namesHold() bool {
	if v.names == nil || len(v.names) != len(v.Instances) {
		return false
	}
	for _, name := range v.names {
		if v.Instances[name] == nil {
			return false
		}
	}
	return true
}

// instanceNames is sorted(v.Instances), kept until one comes or goes.
func (v *View) instanceNames() []string {
	if v.names == nil {
		v.names = sorted(v.Instances)
	}
	return v.names
}

// owned lists the instances of owner ("Kind/name"), sorted by name. Don't
// change the list.
func (v *View) owned(owner string) []*spec.Instance {
	if v.byOwner == nil {
		// One list for them all, each owner's a part of it sized by a
		// count, and filled by name so every part comes out sorted.
		counts := make(map[string]int, len(v.Services)+len(v.Jobs))
		for _, in := range v.Instances {
			counts[in.Owner]++
		}
		all := make([]*spec.Instance, len(v.Instances))
		v.byOwner = make(map[string][]*spec.Instance, len(counts))
		off := 0
		for owner, n := range counts {
			v.byOwner[owner] = all[off : off : off+n]
			off += n
		}
		for _, name := range v.instanceNames() {
			in := v.Instances[name]
			v.byOwner[in.Owner] = append(v.byOwner[in.Owner], in)
		}
	}
	return v.byOwner[owner]
}

// live is an instance that runs or will: wanted and not finished.
func live(in *spec.Instance) bool {
	return in.Spec.Desired == spec.DesiredRun && !in.Status.Terminal()
}

// running is an instance not finished, wanted or not.
func running(in *spec.Instance) bool { return !in.Status.Terminal() }

// holds is an instance with a claim on its node's ports and room: one not
// finished, or a stable one, which starts again where it is.
func holds(in *spec.Instance) bool { return running(in) || in.Spec.Ordinal != nil }

func (v *View) pinService(s *spec.Service) {
	if v.DisruptionServices == nil {
		v.DisruptionServices = make(map[string]uint64)
	}
	v.DisruptionServices[s.Name] = s.Version
}

func (v *View) stop(in *spec.Instance, reason string) {
	if in.Spec.Desired == spec.DesiredStop {
		return
	}
	// A concurrent preemption decrements its owner's ready count in the
	// same batch. Never spend a budget computed before that write, even
	// if the owner opted in after this view was loaded.
	if name, ok := strings.CutPrefix(in.Owner, "Service/"); ok {
		if s := v.Services[name]; s != nil {
			v.pinService(s)
		}
	}
	in.Spec.Desired, in.Spec.Reason = spec.DesiredStop, reason
	save(v, in)
}

// ready is ready for at least minReady.
func (v *View) ready(in *spec.Instance, minReady time.Duration) bool {
	return live(in) && in.Status.Ready && !in.Status.ReadySince.IsZero() && v.Now.Sub(in.Status.ReadySince) >= minReady
}

// newInstance makes and saves an instance of owner on node.
func (v *View) newInstance(ownerKind, ownerName string, gen uint64, ownerLabels map[string]string, t *spec.Template, node string, ports map[string]int, name string) *spec.Instance {
	if name == "" {
		for {
			name = ownerName + "-" + v.NewID()
			if v.Instances[name] == nil {
				break
			}
		}
	}
	labels := map[string]string{}
	for k, val := range ownerLabels {
		labels[k] = val
	}
	for k, val := range t.Labels {
		labels[k] = val
	}
	labels[map[string]string{spec.KindService: "service", spec.KindJob: "job"}[ownerKind]] = ownerName
	in := &spec.Instance{
		Meta:   spec.Meta{Kind: spec.KindInstance, Name: name, Labels: labels, Owner: ownerKind + "/" + ownerName},
		Spec:   spec.InstanceSpec{Node: node, Generation: gen, Template: *t, Ports: ports, Restart: spec.RestartAlways, Desired: spec.DesiredRun},
		Status: spec.InstanceStatus{Phase: spec.PhasePending},
	}
	in.Spec.Tenant = v.TenantOwners[in.Owner]
	if ownerKind == spec.KindService {
		if svc := v.Services[ownerName]; svc != nil && !svc.PreviewUntil.IsZero() {
			// Don't append a stale placement after the preview was closed.
			v.pinService(svc)
			in.Spec.PreviewUID = svc.UID
		}
	}
	v.pinPlacement(node, t)
	v.Instances[name] = in
	v.byOwner, v.names = nil, nil
	return in
}
