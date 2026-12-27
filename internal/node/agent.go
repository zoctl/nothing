// Package node is the agent on each node: it heartbeats to the servers,
// runs the instances placed on its node, reports their status, answers
// the cluster's DNS zone, and serves their logs.
package node

import (
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/user"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/spec"
)

type Config struct {
	Name           string
	IP             string
	Address        string // this agent's API, for logs
	Labels         map[string]string
	Volumes        map[string]string // name: path on this node
	CPU            int               // millicores to offer; 0 for host capacity
	Memory         int               // MiB to offer; 0 for host capacity
	Disk           int32             // MiB offered to placement, not free space
	IOPS           int32
	RecoveryOnly   bool
	Pressure       map[string]int // resource to percentage that counts as high pressure
	Version        string         // running supervisor (also control in standalone mode)
	DataDir        string         // instances live in <DataDir>/instances
	ControlVersion string         // live control process's version file in split mode
	API            *api.Client
	Token          string // what callers of this agent's API must send

	// InstalledVersion checks the binary on disk at each heartbeat.
	// Nil or an empty result means the installed version is unknown.
	InstalledVersion func(control string) string
	// UpgradeIdle is set only on a split supervisor managed by a restarter.
	// It confirms that the local control process runs the installed file.
	UpgradeIdle func() bool
	// TrafficIdle checks for active proxy traffic. On final success it must
	// also stop new admissions until the supervisor exits.
	TrafficIdle func(final bool) bool
	FleetOnly   bool     // require an explicit maintenance cursor for the installed version
	Handoff     *Handoff // planned replacement or a single-child rescue
	// AcceptTrial commits the supervisor slot before any work starts.
	AcceptTrial          func(context.Context) error
	ReportSecretVersions bool

	// Cgroup is where instances' cgroups go on Linux, like /nothing: a
	// cgroup for the node in it, one for each instance in that. Empty
	// for none, and no limits.
	Cgroup string
	// RequireEmptyCgroup checks the whole subtree after the startup sweep
	// and before exiting for an idle upgrade.
	RequireEmptyCgroup bool
	// CgroupMount is where cgroup v2 is (/sys/fs/cgroup); tests set it.
	CgroupMount string

	// Runtimes are what can run here; nil finds them (Detect).
	Runtimes  []Runtime
	Namespace string    // containerd namespace (k8s.io, where zgap imports images)
	Zone      *dns.Zone // kept up to date when set
	// OnSync gets every Node, Instance, Secret (open), Config and Route
	// after each change, for the ingress.
	OnSync        func(objs []*spec.Object)
	CanaryReports func() []spec.CanaryReport
	// OnEndpoints requires fresh leader watches. The timestamp is the
	// request start, zero for an unconfirmed view. Inputs are read-only.
	OnEndpoints func([]*spec.Node, []*spec.Instance, time.Time)

	HeartbeatEvery time.Duration // 10s
	// StaleFor is how long a watch that answers from before the last one
	// is left aside (1m). See watch.
	StaleFor time.Duration
	// LeaveWithin is how long a stopping agent takes at most to tell
	// the servers that nothing here is ready any more (5s). See leave.
	LeaveWithin time.Duration
	LogMax      int64 // bytes per log before it rotates (10 MiB)
	// GC removes what runs here no longer use (gc.go): a pass every
	// GCEvery (1h) takes the images this agent pulled that no run has
	// used for GCImages (72h), and the files but the logs of instances
	// that finished GCFiles ago (24h). Negative for never.
	GCEvery, GCImages, GCFiles time.Duration
	Logf                       func(format string, args ...any)
	// Check runs one probe; tests replace it.
	Check func(ctx context.Context, p *spec.Probe, ip string, port int) error
}

type Agent struct {
	cfg     Config
	fetchHC *http.Client
	rts     map[string]Runtime
	cg      *cgroups // nil without them

	rtMu       sync.RWMutex // rts and cfg.Runtimes, which AddRuntime grows
	mu         sync.Mutex
	runners    map[string]*runner
	partitions map[*runner]*partition // protected by mu, like runners
	dirty      map[string]StatusUpdate
	sending    int                          // status batches awaiting an answer
	values     map[string]map[string]string // Kind/name: data
	seenVer    map[string]uint64            // Kind/name: version, for secrets and configs
	mine       map[string]bool              // the instances the last sync found placed here; nil before the first
	sweep      bool                         // a directory of one that's gone couldn't be removed: look again
	finished   map[string]finished          // the instances here that won't run again, from the last sync
	wsBusy     map[string]bool              // workspaces an instance here that may still run names

	imgMu   sync.Mutex
	imgUse  map[string]int       // imageKey: runs that hold it
	imgSeen map[string]time.Time // imageKey: when a run last let go; only images this agent pulled
	closing bool
	kick    chan struct{}
	resync  chan struct{} // a runner ended for another to start: sync again without waiting for a change
	wg      sync.WaitGroup

	seen                 map[seenKey]seenObj       // the last watch's nodes and instances, decoded; sync's alone
	seenSpare            map[seenKey]seenObj       // the one before, to fill for the next
	seenNodes, seenInsts int                       // how many of each the last watch had
	offlinePlan          []byte                    // last durable assignments, watch goroutine only
	trialFloor           uint64                    // quorum-confirmed before the first watch
	upgradeWait          atomic.Value              // spec.IdleUpgrade; don't block heartbeats on a local check
	lastCheckpoint       atomic.Pointer[time.Time] // nil until attempted, zero if deferred
}

// StatusUpdate is what an agent reports for one instance.
type StatusUpdate struct {
	Name   string              `json:"name"`
	UID    uint64              `json:"uid"`
	Status spec.InstanceStatus `json:"status"`
}

// Heartbeat is what an agent sends every HeartbeatEvery.
type Heartbeat struct {
	Labels   map[string]string   `json:"labels,omitempty"`
	Status   spec.NodeStatus     `json:"status"`
	Canaries []spec.CanaryReport `json:"canaries,omitempty"`
}

// Watch is a blocking list of objects, as /v1/watch answers.
type Watch struct {
	Index   uint64         `json:"index"`
	Objects []*spec.Object `json:"objects"`
	// Unchanged, to a watcher that asked with unchanged=1, is nothing new
	// since its index: no objects come, and the ones it has still hold.
	Unchanged bool `json:"unchanged,omitempty"`
	// Delta, to a watcher that asked with delta=1, is an answer with only
	// the objects written since its index in Objects, and every object
	// there is named in Live, in a full answer's order.
	Delta bool   `json:"delta,omitempty"`
	Live  []Have `json:"live,omitempty"`
}

// Have names one object a watcher should have, and at which write.
type Have struct {
	Ref     string `json:"ref"` // Kind/name
	UID     uint64 `json:"uid"`
	Version uint64 `json:"version"`
}

// Merge is the full list a delta stands for, given the objects the
// watcher had; false when they don't add up to it (another history, a
// server that left one out), and the watcher asks for everything.
func (w *Watch) Merge(had []*spec.Object) ([]*spec.Object, bool) {
	by := make(map[string]*spec.Object, len(had)+len(w.Objects))
	for _, o := range had {
		by[o.Ref()] = o
	}
	for _, o := range w.Objects {
		by[o.Ref()] = o
	}
	out := make([]*spec.Object, 0, len(w.Live))
	for _, h := range w.Live {
		o := by[h.Ref]
		if o == nil || o.UID != h.UID || o.Version != h.Version {
			return nil, false
		}
		out = append(out, o)
	}
	return out, true
}

var checkHC = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func New(cfg Config) *Agent {
	if cfg.CPU == 0 {
		cfg.CPU = goruntime.NumCPU() * 1000
	}
	if cfg.Memory == 0 {
		cfg.Memory = int(hostMemory() >> 20)
	}
	if cfg.HeartbeatEvery == 0 {
		cfg.HeartbeatEvery = 10 * time.Second
	}
	if cfg.LogMax == 0 {
		cfg.LogMax = 10 << 20
	}
	if cfg.StaleFor == 0 {
		cfg.StaleFor = time.Minute
	}
	if cfg.LeaveWithin == 0 {
		cfg.LeaveWithin = 5 * time.Second
	}
	if cfg.GCEvery == 0 {
		cfg.GCEvery = time.Hour
	}
	if cfg.GCImages == 0 {
		cfg.GCImages = 72 * time.Hour
	}
	if cfg.GCFiles == 0 {
		cfg.GCFiles = 24 * time.Hour
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if cfg.Check == nil {
		cfg.Check = check
	}
	if cfg.Namespace == "" {
		cfg.Namespace = "k8s.io"
	}
	if cfg.Runtimes == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		cfg.Runtimes = Detect(ctx, cfg.Namespace)
		cancel()
	}
	a := &Agent{cfg: cfg, fetchHC: &http.Client{Timeout: 30 * time.Minute}, rts: map[string]Runtime{},
		runners: map[string]*runner{}, dirty: map[string]StatusUpdate{}, values: map[string]map[string]string{},
		partitions: make(map[*runner]*partition),
		seenVer:    map[string]uint64{}, kick: make(chan struct{}, 1), resync: make(chan struct{}, 1),
		imgUse: map[string]int{}}
	a.loadImages()
	for _, rt := range cfg.Runtimes {
		a.rts[rt.Name()] = rt
	}
	if mount := cmp.Or(cfg.CgroupMount, cgroupMount); cfg.Cgroup != "" && mount != "" {
		cg, err := newCgroups(mount, cfg.Cgroup, cfg.Name)
		if err != nil {
			cfg.Logf("no resource limits: %v", err)
		} else {
			a.cg = cg
			cfg.Logf("limits on %s in %s%s", strings.Join(cg.controllers(), " and "), mount, cg.base)
		}
	}
	return a
}

// ExecRuntime, Containerd and AppleContainer make runtimes for Config.
func ExecRuntime() Runtime                     { return execRuntime{} }
func Containerd(ctr, namespace string) Runtime { return containerd{ctr: ctr, namespace: namespace} }

// ContainerdRunc is Containerd with runc, a RuncLink, as its runc.
func ContainerdRunc(ctr, namespace, runc string) Runtime {
	return containerd{ctr: ctr, namespace: namespace, runc: runc}
}
func AppleContainer(cli string) Runtime { return appleContainer{cli: cli} }

// AppleContainerAs is Apple's container for an agent run as root: the CLI
// runs as the user name, in their launchd session, where the services
// are. It's plain AppleContainer when the agent already runs as them.
func AppleContainerAs(cli, name string) (Runtime, error) {
	u, err := user.Lookup(name)
	if err != nil {
		return nil, err
	}
	uid, _ := strconv.Atoi(u.Uid)
	gid, _ := strconv.Atoi(u.Gid)
	if uid == os.Getuid() {
		return appleContainer{cli: cli}, nil
	}
	if os.Getuid() != 0 {
		return nil, fmt.Errorf("container as %s: the agent runs as uid %d, not root", name, os.Getuid())
	}
	return appleContainer{cli: cli, as: &owner{uid: uid, gid: gid, name: u.Username}}, nil
}

// AddRuntime offers rt from now on, for one that answered late (Apple's
// container starts at login, after the agent).
func (a *Agent) AddRuntime(rt Runtime) {
	a.rtMu.Lock()
	defer a.rtMu.Unlock()
	if _, ok := a.rts[rt.Name()]; ok {
		return
	}
	a.rts[rt.Name()] = rt
	a.cfg.Runtimes = append(slices.Clone(a.cfg.Runtimes), rt)
}

func (a *Agent) runtimes() []Runtime {
	a.rtMu.RLock()
	defer a.rtMu.RUnlock()
	return a.cfg.Runtimes
}

// RuntimeNames lists what the agent can run.
func (a *Agent) RuntimeNames() []string {
	var out []string
	for _, rt := range a.runtimes() {
		out = append(out, rt.Name())
	}
	return out
}

// runtimeFor picks the runtime for a run; nil when the node has none.
func (a *Agent) runtimeFor(r *spec.Run) Runtime {
	rt := a.pickRuntime(r)
	if rt == nil {
		return nil
	}
	return checkedRuntime{Runtime: rt, agent: a}
}

func (a *Agent) pickRuntime(r *spec.Run) Runtime {
	want := r.RuntimeOf()
	if want != spec.RuntimeImage {
		a.rtMu.RLock()
		defer a.rtMu.RUnlock()
		return a.rts[want]
	}
	for _, rt := range a.runtimes() {
		if rt.Name() != spec.RuntimeExec {
			return rt
		}
	}
	return nil
}

func (a *Agent) value(kind, name, key string) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	v, ok := a.values[kind+"/"+name][key]
	return v, ok
}

// Run works until ctx ends, then stops every run it started, leaving the
// servers believing they run: an agent restart (an upgrade) starts the
// same instances again instead of the controllers replacing them. Running,
// but not ready: the servers are told so first (leave), and the runs get
// their signals after.
//
// The heartbeats go on until the last run has stopped. Runs get as long
// as their stop timeouts, which together can be more than a node may go
// silent: it was called down while it stopped them, and what it ran was
// replaced on other nodes after all.
func (a *Agent) Run(ctx context.Context) error {
	if err := os.MkdirAll(filepath.Join(a.cfg.DataDir, "instances"), 0o711); err != nil {
		return err
	}
	if h := a.cfg.Handoff; h != nil && h.Rescue && !a.noOfflinePlan() {
		return errors.New("rescue: cannot rule out an offline plan")
	}
	// Heartbeats must wait until a new image owns its inherited task.
	runs, stopRuns := context.WithCancel(context.WithoutCancel(ctx))
	defer stopRuns()
	if h := a.cfg.Handoff; h != nil && h.Incoming != nil {
		if err := a.adopt(ctx, runs, h.Incoming); err != nil {
			return fmt.Errorf("supervisor handoff: %w", err)
		}
	} else if a.cfg.AcceptTrial != nil {
		if err := a.confirmTrial(ctx); err != nil {
			return fmt.Errorf("supervisor trial: %w", err)
		}
	} else {
		if a.cfg.Handoff != nil {
			for _, rt := range a.runtimes() {
				if c, ok := rt.(containerd); ok {
					if err := c.requireEmpty(ctx); err != nil {
						return err
					}
				}
			}
			// A failed exec handoff can leave the old workload alive even
			// though this cold supervisor has no handle to it.
			if err := a.cg.prepareHandoff(); err != nil {
				return fmt.Errorf("supervisor handoff: cold startup: %w", err)
			}
		} else {
			a.cg.sweep()
			if a.cfg.RequireEmptyCgroup {
				if err := a.cg.checkEmpty(); err != nil {
					return fmt.Errorf("requireEmptyCgroup: startup sweep: %w", err)
				}
			}
		}
	}
	beat, stopBeat := context.WithCancel(context.WithoutCancel(ctx))
	beats := make(chan struct{})
	go func() { defer close(beats); a.heartbeats(beat) }()
	var wg sync.WaitGroup
	wg.Add(3)
	// When the watch returns for an idle upgrade, stop the sender and GC
	// too. No other goroutine admits runners, even from the offline plan.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() { defer wg.Done(); defer cancel(); a.watch(ctx, runs) }()
	go func() { defer wg.Done(); a.sender(ctx) }()
	go func() { defer wg.Done(); a.gcLoop(ctx) }()
	wg.Wait()
	leaveStarted := time.Now()
	a.leave()
	remaining := a.cfg.LeaveWithin - time.Since(leaveStarted)
	a.mu.Lock()
	a.closing = true
	a.mu.Unlock()
	stopRuns()
	a.wg.Wait()
	a.finishDrains(remaining)
	stopBeat()
	<-beats
	return nil
}

// A planned stop can finish after leave sent the withdrawal. The next
// supervisor won't start a runner to acknowledge it. Only send terminal
// reports still pending for those instances, within the unused leave budget.
func (a *Agent) finishDrains(remaining time.Duration) {
	if remaining <= 0 {
		return
	}
	a.mu.Lock()
	for name, u := range a.dirty {
		r := a.runners[name]
		if u.Status.Phase != spec.PhaseStopped || r == nil || r.uid != u.UID || r.drainUntil.IsZero() {
			delete(a.dirty, name)
		}
	}
	a.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), remaining)
	defer cancel()
	if err := a.flush(ctx, remaining/2); err != nil {
		a.cfg.Logf("could not report the end of a drain: %v", err)
	}
}

func (a *Agent) heartbeat() Heartbeat {
	version := a.cfg.Version
	if a.cfg.ControlVersion != "" {
		if b, err := os.ReadFile(a.cfg.ControlVersion); err == nil && len(b) > 0 {
			version = string(b)
		} else {
			version = "supervisor-only"
		}
	}
	var installed string
	if a.cfg.InstalledVersion != nil {
		installed = a.cfg.InstalledVersion(version)
	}
	return Heartbeat{Labels: a.cfg.Labels, Status: spec.NodeStatus{
		Address: a.cfg.Address, IP: a.cfg.IP, OS: goruntime.GOOS, Arch: goruntime.GOARCH,
		Runtimes: a.RuntimeNames(), Volumes: a.cfg.Volumes, CPU: a.cfg.CPU, Memory: a.cfg.Memory,
		Disk: a.cfg.Disk, IOPS: a.cfg.IOPS, RecoveryOnly: a.cfg.RecoveryOnly,
		Limits: a.cg.controllers(), Ready: true,
		Version: version, SupervisorVersion: a.cfg.Version, InstalledVersion: installed,
		Pressure:    readPressure(a.cfg.Pressure, a.cfg.DataDir),
		IdleUpgrade: a.upgradeState(),
		Rescue:      a.rescueState(),
		FleetOnly:   a.cfg.FleetOnly,
	}}
}

// A server that takes a call and doesn't answer in time is skipped for the
// next: callWithin is past a server's own 10s limit on a write, and well
// inside the 30s a node may go without a heartbeat; watchWithin is past a
// watch's 30s wait.
const (
	callWithin  = 15 * time.Second
	watchWithin = 45 * time.Second
)

func (a *Agent) heartbeats(ctx context.Context) {
	path := "/v1/nodes/" + url.PathEscape(a.cfg.Name) + "/heartbeat"
	for {
		wait := a.cfg.HeartbeatEvery
		hb := a.heartbeat()
		if a.cfg.CanaryReports != nil {
			hb.Canaries = a.cfg.CanaryReports()
		}
		if err := a.cfg.API.DoWithin(ctx, callWithin, http.MethodPost, path, &hb, nil); err != nil {
			if ctx.Err() != nil {
				return
			}
			a.cfg.Logf("heartbeat: %v", err)
			wait = min(wait, 2*time.Second)
		} else {
			a.reclaim()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// reclaim says again what runs here of the instances the servers show as
// lost. A node that was silent past its TTL has them called lost, and one
// with a place of its own waits for its node: its runner never stopped,
// so nothing would report it again and it stayed lost while it ran. It
// follows a heartbeat, which is what makes the node ready to have them.
func (a *Agent) reclaim() {
	a.mu.Lock()
	runners := make([]*runner, 0, len(a.runners))
	for _, r := range a.runners {
		runners = append(runners, r)
	}
	a.mu.Unlock()
	for _, r := range runners {
		select {
		case <-r.done:
			continue
		default:
		}
		if in := r.instance(); in.Status.Phase == spec.PhaseLost && in.Spec.Desired == spec.DesiredRun {
			r.set(func(*spec.InstanceStatus) {})
		}
	}
}

// watch keeps the agent in step with the servers. Any server answers a
// watch from what it has applied, so one that lags (a slow disk) can be
// behind the server asked before it. What's older than the last sync is
// left aside and the next server asked: taken, it would stop the
// instances made since and start the ones stopped since. Only after
// StaleFor of nothing newer is it believed, as a cluster that was set up
// again. A local partition policy, single-holder DNS, TCP routing or handoff
// needs leader reads: don't fall back to an older history, even after StaleFor.
func (a *Agent) watch(ctx, runs context.Context) {
	var index, high uint64 // asked from; the last sync's
	var stale time.Time    // since when the answers are older than high
	var last []*spec.Object
	floor := a.trialFloor // unlike high this never falls on stale fallback
	var refresh time.Duration
	strictRouting := a.cfg.OnEndpoints != nil || a.cfg.Zone != nil && a.cfg.Zone.NeedsLeader()
	var request <-chan os.Signal
	if h := a.cfg.Handoff; h != nil {
		request = h.Request
		strictRouting = true // don't transfer a runner started from stale fallback
		if h.Incoming != nil {
			floor = h.Incoming.Index
		}
	}
	var cached []*spec.Instance
	if h := a.cfg.Handoff; h == nil || !h.Rescue {
		cached = a.loadOffline()
	}
	forward := func(floor uint64) bool {
		h := a.cfg.Handoff
		if h != nil && h.BeforeSync != nil && (floor == 0 || h.BeforeSync(floor) != nil) {
			a.cfg.Logf("rescue: cannot forward watch floor, stopping")
			return false
		}
		return true
	}
	// Only reconsider an upgrade after a successful watch. A resync from
	// cache, a failed watch or a stale fallback doesn't qualify.
	var nextCheckpoint time.Time
	var checkpointError string
	nextUpgrade := time.Now().Add(30 * time.Second)
	upgrade := func() bool {
		if a.cfg.UpgradeIdle == nil || high == 0 || high < floor || time.Now().Before(nextUpgrade) {
			return false
		}
		if refresh != 0 {
			a.upgradeWait.Store(spec.UpgradeAssignments)
			return false
		}
		nextUpgrade = time.Now().Add(30 * time.Second)
		return a.upgradeIdle(ctx, floor)
	}
	for ctx.Err() == nil {
		var w Watch
		confirm := refresh != 0 || strictRouting
		leader := high == 0 || confirm
		path := fmt.Sprintf(watchPath+"&index=%d", index)
		if leader {
			path += "&bootstrap=1"
		}
		if index != 0 {
			wait := cmp.Or(refresh, 30*time.Second)
			if strictRouting {
				wait = min(wait, 5*time.Second)
			}
			path += "&unchanged=1&delta=1&wait=" + wait.String()
		}
		asked := time.Now()
		wctx, cancel := context.WithCancel(ctx)
		var timer *time.Timer
		if len(cached) > 0 {
			timer = time.AfterFunc(4*time.Second, cancel)
		}
		var requested bool
		woke := make(chan bool, 1)
		go func() {
			select {
			case <-a.resync:
				cancel()
				woke <- true
			case <-request:
				cancel()
				requested = true
				woke <- true
			case <-wctx.Done():
				woke <- false
			}
		}()
		err := a.cfg.API.DoWithin(wctx, watchWithin, http.MethodGet, path, nil, &w)
		if timer != nil {
			timer.Stop()
		}
		cancel()
		if <-woke && ctx.Err() == nil {
			if requested {
				index = 0 // even a refusal must return to a full leader watch
				if err := a.handoff(ctx, floor); err != nil {
					a.cfg.Logf("supervisor handoff: %v", err)
				}
				continue
			}
			if confirm {
				index = 0 // a cached resync can't confirm a runner or a role
			} else if high > 0 {
				a.sync(runs, last)
			}
			continue
		}
		if confirm && index != 0 {
			// Readiness is checked BEFORE a long poll. Its server might
			// no longer lead when it answers. Use it only as a wakeup,
			// then ask for a nonblocking full view, even on a quiet cluster.
			index = 0
			if err == nil {
				if w.Index > floor {
					floor = w.Index
					if !forward(floor) {
						return
					}
				}
				continue
			}
		}
		if err == nil && leader && (w.Unchanged || w.Delta || w.Index < floor) {
			err = fmt.Errorf("want full leader watch at or above %d, got index %d", floor, w.Index)
			a.cfg.API.Skip()
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			a.cfg.Logf("watch: %v", err)
			if len(cached) > 0 {
				a.restoreOffline(runs, cached)
				cached = nil
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}
		if w.Unchanged && w.Index == index && index != 0 {
			// Nothing new in the wait: what it has, once more.
			a.sync(runs, last)
			if upgrade() {
				return
			}
			continue
		}
		if w.Unchanged {
			index = 0 // unchanged since another index than the one here: start over
			continue
		}
		if w.Index < high {
			// Asked from what's here, a server waits until it's past it,
			// which one a little behind soon is, and answers with what it
			// has when the wait runs out.
			index = high
			if stale.IsZero() {
				stale = time.Now()
				a.cfg.Logf("watch: a server at %d is behind the %d here: asking the next", w.Index, high)
			}
			if time.Since(stale) < a.cfg.StaleFor {
				a.cfg.API.Skip()
				if pause := min(2*time.Second, a.cfg.StaleFor/10); time.Since(asked) < pause {
					select {
					case <-ctx.Done():
						return
					case <-time.After(pause):
					}
				}
				continue
			}
			a.cfg.Logf("watch: nothing past %d in %s: taking the servers at %d", high, a.cfg.StaleFor, w.Index)
		}
		stale = time.Time{}
		if w.Delta {
			// Only what changed: the rest is what it has.
			all, ok := w.Merge(last)
			if !ok || w.Index <= index {
				a.cfg.Logf("watch: a delta from %d to %d doesn't fit what's here: asking for everything", index, w.Index)
				index = 0
				continue
			}
			index, w.Objects = w.Index, all
		} else {
			index = w.Index
		}
		high = index
		cached = nil
		last = w.Objects
		if ctx.Err() != nil {
			return // stopping: nothing new is started
		}
		floor = max(floor, index)
		// The server reads the index before it encodes the objects. A
		// concurrent write can put an assignment ahead of that index.
		for _, o := range w.Objects {
			floor = max(floor, o.Version)
		}
		var confirmed time.Time
		if leader && index != 0 {
			confirmed = asked // charge retries and decoding to the timeout
		}
		h := a.cfg.Handoff
		if !forward(floor) || h != nil && h.BeforeSync != nil && confirmed.IsZero() {
			return
		}
		if h != nil && h.Disarm != nil {
			// Never keep an old checkpoint into a later maintenance window.
			var view supervisorView
			if a.supervisorObjects(ctx, &w, &view) != nil || view.node.UID != h.Incoming.NodeUID || view.node.Spec.Drain {
				if err := h.Disarm(); err != nil {
					a.cfg.Logf("supervisor fallback: cannot disarm: %v", err)
					return
				}
				h.BeforeSync, h.Disarm = nil, nil
				a.cfg.Logf("supervisor fallback: disarmed")
			}
		}
		refresh = a.syncFrom(runs, w.Objects, confirmed)
		if h != nil && h.Rescue && h.BeforeSync != nil && !time.Now().Before(nextCheckpoint) {
			nextCheckpoint = time.Now().Add(5 * time.Second)
			err := a.checkpoint(ctx, &w, floor)
			a.recordCheckpoint(err)
			if err != nil {
				if err.Error() != checkpointError {
					checkpointError = err.Error()
					a.cfg.Logf("rescue: checkpoint deferred: %v", err)
				}
			} else {
				checkpointError = ""
			}
		}
		if upgrade() {
			return
		}
		if refresh != 0 && confirmed.IsZero() {
			index = 0 // first sight on a follower: ask the leader now
		}
	}
}

// leave tells the servers, as the agent stops, that nothing it runs is
// ready or in a role from here on, and only then lets the runs end. They
// stay running to the servers, so the next agent starts them again, but
// for as long as that takes (the stop timeouts, a new binary, the starts)
// they answer nobody: the names and the ingress went on sending callers
// to them, and a database's primary kept its name while it was down.
//
// It takes LeaveWithin at most, half of it for a server that doesn't
// answer: with no server to tell, the runs stop all the same.
func (a *Agent) leave() {
	a.mu.Lock()
	runners := make([]*runner, 0, len(a.runners))
	for _, r := range a.runners {
		runners = append(runners, r)
	}
	a.mu.Unlock()
	for _, r := range runners {
		r.leave()
	}
	ctx, cancel := context.WithTimeout(context.Background(), a.cfg.LeaveWithin)
	defer cancel()
	if err := a.flush(ctx, a.cfg.LeaveWithin/2); err != nil {
		a.cfg.Logf("stopping with the servers not told: they have what ran here as ready until it's back")
	}
}

// A watch brings every node and instance of the cluster after every
// change to one of them. An object's version is the index of its last
// write, so one with the UID and version it had the last time is the
// one decoded then.
type seenKey struct{ kind, name string }

type seenObj struct {
	uid, version uint64
	typed        any
}

// seenBefore is o as the last sync decoded it, kept for the next in seen,
// or nil when it's new or changed. Nothing changes a decoded object.
func seenBefore[T any](a *Agent, seen map[seenKey]seenObj, o *spec.Object) *T {
	k := seenKey{o.Kind, o.Name}
	e, ok := a.seen[k]
	if !ok || e.uid != o.UID || e.version != o.Version || o.Version == 0 {
		return nil
	}
	t, ok := e.typed.(*T)
	if !ok {
		return nil
	}
	seen[k] = e
	return t
}

func (a *Agent) sync(ctx context.Context, objs []*spec.Object) {
	a.syncFrom(ctx, objs, time.Time{})
}

// syncFrom returns the maximum wait for the next leader watch, or zero
// when ordinary follower watches suffice. Cached views have no confirmation.
func (a *Agent) syncFrom(ctx context.Context, objs []*spec.Object, confirmed time.Time) time.Duration {
	var refresh time.Duration
	// The table of what was decoded and the two lists are as large as the
	// cluster and made on every watch: the table before last is emptied
	// and used again, and the lists start at the size they had.
	nodes := make([]*spec.Node, 0, a.seenNodes)
	instances := make([]*spec.Instance, 0, a.seenInsts)
	values := map[string]map[string]string{}
	versions := map[string]uint64{}
	seen := a.seenSpare
	if seen == nil {
		seen = make(map[seenKey]seenObj, len(a.seen))
	}
	clear(seen)
	defer func() {
		a.seen, a.seenSpare = seen, a.seen
		a.seenNodes, a.seenInsts = len(nodes), len(instances)
	}()
	for _, o := range objs {
		switch o.Kind {
		case spec.KindNode:
			if n := seenBefore[spec.Node](a, seen, o); n != nil {
				nodes = append(nodes, n)
			} else if n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o); err == nil {
				nodes = append(nodes, n)
				seen[seenKey{o.Kind, o.Name}] = seenObj{o.UID, o.Version, n}
			}
		case spec.KindInstance:
			if in := seenBefore[spec.Instance](a, seen, o); in != nil {
				instances = append(instances, in)
			} else if in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o); err == nil {
				instances = append(instances, in)
				seen[seenKey{o.Kind, o.Name}] = seenObj{o.UID, o.Version, in}
			}
		case spec.KindSecret, spec.KindConfig:
			var s struct {
				Data map[string]string `json:"data"`
			}
			json.Unmarshal(o.Spec, &s)
			values[o.Ref()] = s.Data
			versions[o.Ref()] = o.Version
		}
	}
	a.saveOffline(instances)
	if a.cfg.Zone != nil {
		a.cfg.Zone.UpdateFrom(nodes, instances, confirmed)
	}
	if a.cfg.OnEndpoints != nil {
		a.cfg.OnEndpoints(nodes, instances, confirmed)
	}
	if a.cfg.OnSync != nil {
		a.cfg.OnSync(objs)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	changed := len(versions) != len(a.seenVer)
	for k, v := range versions {
		if a.seenVer[k] != v {
			changed = true
		}
	}
	a.values, a.seenVer = values, versions

	mine := map[string]bool{}
	done := map[string]finished{}
	busy := map[string]bool{}
	defer func() { a.finished, a.wsBusy = done, busy }()
	for _, in := range instances {
		if in.Spec.Node != a.cfg.Name {
			continue
		}
		mine[in.Name] = true
		switch in.Status.Phase {
		case spec.PhaseSucceeded, spec.PhaseFailed, spec.PhaseStopped:
			done[in.Name] = finished{in.UID, in.Status.Finished, in.Spec.Template.Workspace}
		default:
			if ws := in.Spec.Template.Workspace; ws != "" {
				busy[ws] = true
			}
		}
		r := a.runners[in.Name]
		var until time.Time
		if p := in.Spec.Template.Partition; p != nil && in.Spec.Desired == spec.DesiredRun {
			if in.Status.Terminal() && in.Status.Phase != spec.PhaseLost {
				if r != nil {
					r.stop("assignment finished")
				}
				continue
			}
			wait := min(5*time.Second, max(time.Second, p.StopAfter.D())/4)
			refresh = min(cmp.Or(refresh, wait), wait)
			until = confirmed.Add(p.StopAfter.D())
			if confirmed.IsZero() || !time.Now().Before(until) {
				continue
			}
		}
		if r != nil && r.uid == in.UID && r.gen != in.Spec.Generation && in.Spec.Desired == spec.DesiredRun {
			// The same instance from another template than the one it
			// runs: a runner keeps the template it started with.
			r.renew()
		}
		if r != nil && (r.uid != in.UID || r.renewing()) {
			// Replaced under the same name: the old one goes first.
			if r.uid != in.UID {
				r.stop("replaced")
			}
			select {
			case <-r.done:
				delete(a.runners, in.Name)
				r = nil
			default:
				continue
			}
		}
		if r != nil {
			if guard := a.partitions[r]; guard != nil && !until.IsZero() {
				guard.confirm(until)
			}
			r.update(in)
			if changed {
				r.refresh()
			}
			continue
		}
		if in.Spec.Desired != spec.DesiredRun {
			// Expiry deliberately reports no terminal phase. If the controller
			// requested a stop meanwhile, acknowledge it once the runner is gone.
			if in.Spec.Template.Partition != nil && in.Spec.Desired == spec.DesiredStop && !in.Status.Terminal() {
				st := in.Status
				st.Phase, st.Finished, st.Message = spec.PhaseStopped, time.Now(), in.Spec.Reason
				st.Ready, st.Roles, st.ReadySince = false, nil, time.Time{}
				a.reportLocked(in.Name, in.UID, st)
			}
			continue
		}
		switch in.Status.Phase {
		case "", spec.PhasePending, spec.PhaseRunning, spec.PhaseLost:
		default:
			continue
		}
		a.startRunner(ctx, in, until)
	}
	// Directories are looked through when one may have been left: at
	// the start, when an instance that was here no longer is, when a
	// runner that ended was let go, and after a removal that failed.
	// Not on every watch: it's a read of the disk with the lock held.
	gone := a.mine == nil || a.sweep
	for name := range a.mine {
		if !mine[name] {
			gone = true
		}
	}
	a.mine = mine
	for name, r := range a.runners {
		select {
		case <-r.done:
			if !mine[name] || r.isStopped() {
				delete(a.runners, name)
				gone = true
			}
			continue
		default:
		}
		if !mine[name] {
			r.deleted = true
			r.stop("instance deleted")
		}
	}
	if !gone {
		return refresh
	}
	// Directories of instances that are gone, and workspaces no
	// instance here names any more: their runs are gone.
	a.sweep = false
	used := map[string]bool{}
	for _, in := range instances {
		if in.Spec.Node == a.cfg.Name && in.Spec.Template.Workspace != "" {
			used[in.Spec.Template.Workspace] = true
		}
	}
	wss, _ := os.ReadDir(filepath.Join(a.cfg.DataDir, "workspaces"))
	for _, e := range wss {
		if !used[e.Name()] && os.RemoveAll(filepath.Join(a.cfg.DataDir, "workspaces", e.Name())) != nil {
			a.sweep = true
		}
	}
	entries, _ := os.ReadDir(filepath.Join(a.cfg.DataDir, "instances"))
	for _, e := range entries {
		if !mine[e.Name()] && a.runners[e.Name()] == nil {
			if os.RemoveAll(filepath.Join(a.cfg.DataDir, "instances", e.Name())) != nil {
				a.sweep = true
			}
		}
	}
	return refresh
}

// startRunner requires a.mu.
func (a *Agent) startRunner(ctx context.Context, in *spec.Instance, until time.Time) {
	r := newRunner(a, in)
	if in.Spec.Template.Partition != nil {
		if !time.Now().Before(until) {
			return
		}
		ctx = a.guard(ctx, r, until)
	}
	a.runRunner(ctx, r)
}

// runRunner registers either a new runner or an inherited one under a.mu.
func (a *Agent) runRunner(ctx context.Context, r *runner) {
	a.runners[r.name] = r
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		r.run(ctx)
		a.mu.Lock()
		if guard := a.partitions[r]; guard != nil {
			guard.timer.Stop()
			guard.cancel()
			delete(a.partitions, r)
		}
		defer a.mu.Unlock()
		if r.renewing() {
			select {
			case a.resync <- struct{}{}:
			default:
			}
		}
		if r.deleted && a.runners[r.name] == r {
			delete(a.runners, r.name)
			os.RemoveAll(r.dir)
		}
	}()
}

// report queues an instance's status for the servers.
func (a *Agent) report(name string, uid uint64, st spec.InstanceStatus) {
	a.mu.Lock()
	defer a.mu.Unlock()
	// A probe can copy readiness before leave or a drain and queue it
	// after withdrawal. Nor should an old drain report undo a final stop.
	if r := a.runners[name]; r != nil && r.uid == uid && !st.Terminal() {
		r.mu.Lock()
		withdrawn := r.leaving || r.isStopped()
		finished := r.status.Terminal()
		// A concurrent probe may have copied task status before a restart.
		// Don't put its old launch versions back after the new ones.
		if r.transfer {
			// A delayed report must not roll back the launch or readiness
			// that both sides of a handoff compare with the leader.
			st = r.status
		}
		if r.transfer || a.cfg.ReportSecretVersions {
			st.Tasks = maps.Clone(r.status.Tasks)
		}
		r.mu.Unlock()
		if finished || (withdrawn && (st.Ready || len(st.Roles) > 0)) {
			return
		}
	}
	a.reportLocked(name, uid, st)
}

func (a *Agent) reportLocked(name string, uid uint64, st spec.InstanceStatus) {
	if a.closing && st.Phase != spec.PhaseStopped {
		return
	}
	a.dirty[name] = StatusUpdate{Name: name, UID: uid, Status: st}
	select {
	case a.kick <- struct{}{}:
	default:
	}
}

func (a *Agent) sender(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.kick:
		}
		// Let a burst of changes go in one write.
		select {
		case <-ctx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
		for a.flush(ctx, callWithin) != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}
}

// flush sends what changed, giving each server within to answer, and
// keeps what no server took for the next time.
func (a *Agent) flush(ctx context.Context, within time.Duration) error {
	a.mu.Lock()
	batch := make([]StatusUpdate, 0, len(a.dirty))
	for _, u := range a.dirty {
		batch = append(batch, u)
	}
	if len(batch) == 0 {
		a.mu.Unlock()
		return nil
	}
	a.dirty = map[string]StatusUpdate{}
	a.sending++
	a.mu.Unlock()
	defer func() { a.mu.Lock(); a.sending--; a.mu.Unlock() }()
	err := a.cfg.API.DoWithin(ctx, within, http.MethodPost, "/v1/nodes/"+url.PathEscape(a.cfg.Name)+"/status", batch, nil)
	if err != nil {
		var ae *api.Error
		if errors.As(err, &ae) && ae.Status < 500 {
			a.cfg.Logf("status: %v", err) // refused for good: don't retry
			return nil
		}
		a.cfg.Logf("status: %v", err)
		a.mu.Lock()
		for _, u := range batch {
			if _, newer := a.dirty[u.Name]; !newer {
				a.dirty[u.Name] = u
			}
		}
		a.mu.Unlock()
	}
	return err
}

// Handler serves the agent's API: GET
// /v1/agent/instances/{name}/logs?run=&tail=&lines=&follow= (lines, when
// given, is the last lines and wins over tail's bytes)
// and GET /v1/agent/top (Usage).
func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/agent/instances/{name}/logs", a.logs)
	mux.HandleFunc("GET /v1/agent/top", a.top)
	mux.HandleFunc("POST /v1/agent/gc", a.gcNow)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("Authorization")
		if a.cfg.Token != "" && subtle.ConstantTimeCompare([]byte(got), []byte("Bearer "+a.cfg.Token)) != 1 {
			http.Error(w, `{"error":"bad token"}`, http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (a *Agent) logs(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	run := r.URL.Query().Get("run")
	if run == "" {
		run = "main"
	}
	if spec.ValidName(name, 63) != nil || spec.ValidName(run, 63) != nil {
		http.Error(w, `{"error":"bad name"}`, http.StatusBadRequest)
		return
	}
	p := filepath.Join(a.cfg.DataDir, "instances", name, ".logs", run+".log")
	log, err := openLog(p)
	if err != nil {
		http.Error(w, `{"error":"no logs for that instance here"}`, http.StatusNotFound)
		return
	}
	defer log.close()
	n, _ := strconv.ParseInt(r.URL.Query().Get("tail"), 10, 64)
	if n <= 0 {
		n = 64 << 10
	}
	var data []byte
	var pos logPos
	if k, perr := strconv.Atoi(r.URL.Query().Get("lines")); perr == nil && k >= 0 {
		data, pos, err = log.tailLines(k)
	} else {
		data, pos, err = log.tail(n)
	}
	if err != nil {
		http.Error(w, `{"error":"no logs for that instance here"}`, http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if _, err := w.Write(data); err != nil {
		return
	}
	if r.URL.Query().Get("follow") == "" {
		return
	}
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}
	log.follow(r.Context(), pos, w, flusher)
}

// follow copies what's written to the log after pos, where the tail before
// it ended. Keep the original descriptor even if it has already rotated.
func (l *logReader) follow(ctx context.Context, pos logPos, w io.Writer, flusher http.Flusher) {
	if _, err := l.f.Seek(pos.end, io.SeekStart); err != nil {
		return
	}
	buf := make([]byte, 32<<10)
	for ctx.Err() == nil {
		n, err := l.f.Read(buf)
		if err != nil && err != io.EOF {
			return
		}
		if n > 0 {
			if _, err := w.Write(buf[:n]); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
			continue
		}
		st, err := l.root.Lstat(l.name)
		if errors.Is(err, os.ErrNotExist) {
			// A rotation briefly leaves only .1. Removal of the whole
			// directory ends this stream, even if the name is reused.
			if _, err := l.root.Lstat(l.name + ".1"); err != nil {
				return
			}
		} else if err != nil {
			return
		} else if !os.SameFile(st, pos.fi) {
			next, err := l.open(l.name)
			if err != nil {
				return
			}
			// Drain anything appended between EOF and the rename.
			if _, err := io.Copy(w, l.f); err != nil {
				next.Close()
				return
			}
			l.f.Close()
			l.f = next
			pos.fi, err = next.Stat()
			if err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}
