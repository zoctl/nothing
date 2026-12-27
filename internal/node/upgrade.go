package node

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// A scoped tenant worker must advertise sandbox support even on bootstrap.
const watchPath = "/v1/watch?kinds=Node,Instance,Secret,Config,Route&sandbox=1"

func (a *Agent) noOfflinePlan() bool {
	data, err := os.ReadFile(filepath.Join(a.cfg.DataDir, "offline.json"))
	return errors.Is(err, os.ErrNotExist) || (err == nil && string(data) == "null")
}

type trialSoakKey struct{}

// WithTrialSoak delays slot acceptance while the candidate repeats its
// startup checks. The manager bounds the whole trial, not just one probe.
func WithTrialSoak(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, trialSoakKey{}, d)
}

// confirmTrial probes bootstrap without reconciling the result. After
// acceptance the normal watcher keeps only the confirmed index as a floor.
func (a *Agent) confirmTrial(ctx context.Context) error {
	soak, _ := ctx.Value(trialSoakKey{}).(time.Duration)
	var until time.Time
	var previous api.TrialCheck
	for {
		// The last probe must start after the window, not just finish then.
		final := soak == 0 || !until.IsZero() && time.Until(until) <= 0
		if err := a.trialRound(ctx, &previous, final); err != nil || final {
			return err
		}
		if until.IsZero() {
			until = time.Now().Add(soak)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(5*time.Second, time.Until(until))):
		}
	}
}

func (a *Agent) trialRound(ctx context.Context, previous *api.TrialCheck, final bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.cg.checkEmpty(); err != nil {
		return err
	}
	if !a.noOfflinePlan() {
		return errors.New("cannot rule out an offline plan")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var view supervisorView
	if err := a.inspectSupervisor(ctx, &view); err != nil {
		return err
	}
	if previous.UID != 0 && (view.node.UID != previous.UID || view.node.Version != previous.Version || view.index < previous.WatchIndex) {
		return errors.New("supervisor trial node changed or leader watch regressed")
	}
	if len(view.live) != 0 {
		return errors.New("unfinished or lost assignment")
	}
	// A leader isolated from the majority can still serve a bootstrap watch.
	// Confirm that exact Node revision and recheck placements before promotion.
	var raw json.RawMessage
	path := "/v1/upgrade/trial/" + url.PathEscape(a.cfg.Name)
	if err := a.cfg.API.DoWithin(ctx, 5*time.Second, http.MethodGet, path, nil, &raw); err != nil {
		return errors.New("supervisor trial quorum check unavailable")
	}
	var check api.TrialCheck
	if json.Unmarshal(raw, &check) != nil || check.Node != view.node.Name ||
		check.UID != view.node.UID || check.Version != view.node.Version || check.WatchIndex < view.floor ||
		!check.Cordoned || check.Assignments == nil || *check.Assignments != 0 {
		return errors.New("supervisor trial could not confirm the same empty cordoned node")
	}
	if err := a.cg.checkEmpty(); err != nil {
		return err
	}
	if !a.noOfflinePlan() {
		return errors.New("cannot rule out an offline plan")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !final {
		*previous = check
		return nil
	}
	a.trialFloor = check.WatchIndex
	return a.cfg.AcceptTrial(ctx)
}

type supervisorView struct {
	index uint64
	floor uint64 // include writes that raced the watch index
	node  *spec.Node
	live  []*spec.Instance
}

// Both a trial and a handoff need a full leader response, not the
// supervisor's cached assignments or a follower's view.
func (a *Agent) inspectSupervisor(ctx context.Context, view *supervisorView) error {
	var raw json.RawMessage
	if err := a.cfg.API.DoWithin(ctx, 5*time.Second, http.MethodGet, watchPath+"&index=0&bootstrap=1", nil, &raw); err != nil {
		return errors.New("leader watch unavailable")
	}
	var w Watch
	if json.Unmarshal(raw, &w) != nil {
		return errors.New("invalid leader watch")
	}
	return a.supervisorObjects(ctx, &w, view)
}

func (a *Agent) supervisorObjects(ctx context.Context, w *Watch, view *supervisorView) error {
	if w.Index == 0 || w.Unchanged || w.Delta || len(w.Live) != 0 {
		return errors.New("expected a full leader watch")
	}
	view.index, view.floor = w.Index, w.Index
	for _, o := range w.Objects {
		if o == nil || o.Name == "" || o.UID == 0 || o.Version == 0 {
			return errors.New("invalid watch object")
		}
		view.floor = max(view.floor, o.Version)
		switch o.Kind {
		case spec.KindNode:
			if o.Name != a.cfg.Name {
				continue
			}
			n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
			if err != nil || view.node != nil || !n.Spec.Unschedulable || n.Status.Address != a.cfg.Address {
				return errors.New("expected one cordoned node at this address")
			}
			runtimes := a.RuntimeNames()
			if len(runtimes) == 0 {
				return errors.New("no runtimes available")
			}
			for _, rt := range n.Status.Runtimes {
				if !slices.Contains(runtimes, rt) {
					return errors.New("previous runtime unavailable")
				}
			}
			view.node = n
		case spec.KindInstance:
			in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
			if err != nil || in.Spec.Node == "" {
				return errors.New("invalid watched instance")
			}
			if in.Spec.Node == a.cfg.Name && (!in.Status.Terminal() || in.Status.Phase == spec.PhaseLost) {
				view.live = append(view.live, in)
			}
		}
	}
	if view.node == nil {
		return errors.New("node missing from leader watch")
	}
	return ctx.Err()
}

// upgradeIdle runs only on the watch goroutine, between syncs. Returning
// true ends that goroutine: later assignments wait for the next supervisor.
func (a *Agent) upgradeIdle(ctx context.Context, floor uint64) bool {
	if a.cfg.UpgradeIdle == nil || a.cfg.ControlVersion == "" || a.cfg.Version == "" || floor == 0 || !a.idle() {
		return false
	}
	hb := a.heartbeat()
	target := hb.Status.Version
	if target == "" || target == "supervisor-only" || target == a.cfg.Version || target != hb.Status.InstalledVersion {
		a.upgradeWait.Store(spec.UpgradeEnabled)
		return false
	}
	if !a.cfg.UpgradeIdle() {
		a.upgradeWait.Store(spec.UpgradeControl)
		return false
	}
	// A failed attempt to clear the offline plan must not permit a stale
	// assignment to start if the cluster goes away during the restart.
	if !a.noOfflinePlan() {
		a.upgradeWait.Store(spec.UpgradePlan)
		return false
	}
	if !a.upgradeCgroupEmpty() || !a.upgradeTrafficIdle(false) {
		return false
	}
	a.upgradeWait.Store(spec.UpgradeCheck)
	hb.Status.IdleUpgrade = spec.UpgradeCheck
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var reply struct {
		Idle  bool   `json:"idle"`
		Index uint64 `json:"index"`
		Fleet string `json:"fleet"`
	}
	path := "/v1/nodes/" + url.PathEscape(a.cfg.Name) + "/heartbeat?idle=1"
	if a.cfg.FleetOnly {
		path += "&fleet=" + url.QueryEscape(target)
	}
	// Decode only the successful reply. A partial response from one server
	// must not fill in fields missing from an older server on retry.
	var raw json.RawMessage
	if err := a.cfg.API.Do(ctx, http.MethodPost, path, &hb, &raw); err != nil {
		return false
	}
	if json.Unmarshal(raw, &reply) != nil || !reply.Idle || reply.Index < floor || a.cfg.FleetOnly && reply.Fleet != target {
		return false
	}
	st := a.heartbeat().Status
	if st.Version != target || st.InstalledVersion != target || !a.cfg.UpgradeIdle() ||
		!a.idle() || !a.upgradeCgroupEmpty() || ctx.Err() != nil {
		return false
	}
	// Last fallible step: a successful check stops new proxy admissions.
	if !a.upgradeTrafficIdle(true) {
		return false
	}
	a.cfg.Logf("idle supervisor: exiting for upgrade from %s to %s", a.cfg.Version, target)
	return true
}

func (a *Agent) upgradeTrafficIdle(final bool) bool {
	if a.cfg.TrafficIdle != nil && !a.cfg.TrafficIdle(final) {
		a.upgradeWait.Store(spec.UpgradeTraffic)
		return false
	}
	return true
}

// Checking for an idle upgrade must never sweep a live node.
func (a *Agent) upgradeCgroupEmpty() bool {
	if a.cfg.RequireEmptyCgroup && a.cg.checkEmpty() != nil {
		a.upgradeWait.Store(spec.UpgradeCgroup)
		return false
	}
	return true
}

func (a *Agent) upgradeState() spec.IdleUpgrade {
	if a.cfg.ControlVersion == "" {
		return ""
	}
	if a.cfg.Handoff != nil {
		if h := a.cfg.Handoff; h.Rescue || h.Incoming != nil && h.Request == nil {
			return spec.UpgradeManual
		}
		return spec.UpgradeHandoff
	}
	if a.cfg.UpgradeIdle == nil {
		return spec.UpgradeManual
	}
	if reason, ok := a.upgradeWait.Load().(spec.IdleUpgrade); ok {
		return reason
	}
	return spec.UpgradeWatch
}

func (a *Agent) idle() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.mine == nil {
		a.upgradeWait.Store(spec.UpgradeWatch)
		return false
	}
	if len(a.mine) != len(a.finished) {
		a.upgradeWait.Store(spec.UpgradeAssignments)
		return false
	}
	if len(a.dirty) != 0 || a.sending != 0 {
		a.upgradeWait.Store(spec.UpgradeReports)
		return false
	}
	if len(a.partitions) != 0 {
		a.upgradeWait.Store(spec.UpgradeRunners)
		return false
	}
	for _, r := range a.runners {
		select {
		case <-r.done:
		default:
			a.upgradeWait.Store(spec.UpgradeRunners)
			return false
		}
	}
	return true
}
