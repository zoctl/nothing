package store

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const RaftObject = "Raft/cluster"

// Use the same numeric member ID as the etcd gateway, not a peer address.
type RaftEvent struct {
	Type      string `json:"type"`
	Term      uint64 `json:"term"`
	MemberID  int64  `json:"memberID,string"`
	AuditOnly bool   `json:"auditOnly,omitempty"`
}

// ClusterEvent records a transition without either object's contents.
// A rollback and its new generation, for example, share a Raft index.
type ClusterEvent struct {
	Index      uint64    `json:"index"`
	Time       time.Time `json:"time"`
	Object     string    `json:"object"`
	UID        uint64    `json:"uid"`
	Generation uint64    `json:"generation"`
	Type       string    `json:"type"`
	Approver   string    `json:"approver,omitempty"`
	Term       uint64    `json:"term,omitempty"`
	MemberID   int64     `json:"memberID,string,omitempty"`
	Decision   string    `json:"decision,omitempty"`
	Node       string    `json:"node,omitempty"`
}

const keepClusterEvents = 1024

type eventRing struct {
	items []ClusterEvent
	first int
}

func (r *eventRing) add(e ClusterEvent) {
	// Allowlist even on restore. In particular a phase comes from an agent,
	// not necessarily from one of our own constants.
	if e.Object == RaftObject {
		if e.Term == 0 || e.MemberID < 0 || (e.Type != "leaderElected" && e.Type != "voterAdded" && e.Type != "voterRemoved") {
			return
		}
		e.UID, e.Generation, e.Approver = 0, 0, ""
		e.Decision, e.Node = "", ""
	} else {
		e.Term, e.MemberID = 0, 0
		switch e.Type {
		case "maintenance", "created", "deleted", "spec", "status", "ready", "notReady", "restarted", "pressureChanged",
			"preemptionRequested",
			"canaryStep", "canaryApprovalNeeded", "canaryApproved", "canaryPromoted", "canaryRolledBack",
			"rolloutStarted", "rolloutReady", "rolloutIncomplete", "rolledBack", "manualRollback",
			spec.PhasePending, spec.PhaseRunning, spec.PhaseSucceeded, spec.PhaseFailed,
			spec.PhaseStopped, spec.PhaseLost, spec.JobCancelled:
		default:
			return
		}
		kind, name, ok := strings.Cut(e.Object, "/")
		if !ok || !slices.Contains(spec.Kinds, kind) || len(name) > 63 || spec.ValidName(name, 63) != nil {
			return
		}
		delegated := kind == spec.KindRoute && e.Type == "canaryApproved" ||
			(kind == spec.KindService || kind == spec.KindRoute) && e.Type == "manualRollback" ||
			kind == spec.KindRun && e.Type == "created"
		if !delegated || e.Approver != "" && spec.ValidName(e.Approver, 63) != nil {
			e.Approver = ""
		}
		if e.Decision != "" || e.Node != "" {
			e.filterDecision(kind)
		}
		if e.Type == "maintenance" && e.Decision == "" {
			return
		}
	}
	e.Time = e.Time.UTC()
	if len(r.items) < keepClusterEvents {
		r.items = append(r.items, e)
		return
	}
	r.items[r.first] = e
	r.first = (r.first + 1) % keepClusterEvents
}

func (r *eventRing) list() []ClusterEvent {
	out := make([]ClusterEvent, 0, len(r.items))
	out = append(out, r.items[r.first:]...)
	return append(out, r.items[:r.first]...)
}

// ClusterEvents returns a copy in apply order and the store index of that read.
func (s *Store) ClusterEvents() ([]ClusterEvent, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.events.list(), s.index
}

func (r *eventRing) record(index uint64, b *Batch, before, after *spec.Object) {
	o := after
	if o == nil {
		o = before
	}
	emit := func(typ string) {
		e := ClusterEvent{Index: index, Time: b.Time, Object: o.Ref(), UID: o.UID, Generation: o.Generation, Type: typ, Approver: b.Approver}
		if b.DecisionEvents {
			e.decision(before, o)
		}
		r.add(e)
	}
	switch {
	case before == nil:
		emit("created")
		return
	case after == nil:
		emit("deleted")
		return
	case before.Generation != after.Generation:
		emit("spec")
		if b.ManualRollback && historyKinds[o.Kind] {
			emit("manualRollback")
		}
		if o.Kind == spec.KindInstance {
			var in struct{ Desired, Reason string }
			if json.Unmarshal(o.Spec, &in) == nil && in.Desired == spec.DesiredStop && strings.HasPrefix(in.Reason, "preempted for Service/") {
				emit("preemptionRequested")
			}
		}
	}
	if bytes.Equal(before.Status, after.Status) {
		return
	}
	// Compare only the parts that mark progress. Heartbeats, timestamps,
	// task output and changes to a message shouldn't evict real transitions.
	switch o.Kind {
	case spec.KindJob, spec.KindRun, spec.KindInstance, spec.KindNode:
		if b.DecisionEvents && o.Kind == spec.KindJob {
			emit("maintenance")
		}
		type state struct {
			Phase              string
			Ready              bool
			Pressure           map[string]string
			Restarts, Attempts int64
		}
		a, b := eventStates[state](before, after)
		if a.Phase != b.Phase && o.Kind != spec.KindNode {
			switch b.Phase {
			case spec.PhasePending, spec.PhaseRunning, spec.PhaseSucceeded, spec.PhaseFailed:
				emit(b.Phase)
			case spec.PhaseStopped, spec.PhaseLost:
				if o.Kind == spec.KindInstance {
					emit(b.Phase)
				}
			case spec.JobCancelled:
				if o.Kind != spec.KindInstance {
					emit(b.Phase)
				}
			}
		}
		if a.Ready != b.Ready && (o.Kind == spec.KindInstance || o.Kind == spec.KindNode) {
			if b.Ready {
				emit("ready")
			} else {
				emit("notReady")
			}
		}
		if o.Kind == spec.KindNode && !maps.Equal(a.Pressure, b.Pressure) {
			emit("pressureChanged")
		}
		if o.Kind == spec.KindInstance && b.Restarts > a.Restarts {
			emit("restarted")
		}
		if o.Kind == spec.KindJob && a.Attempts != b.Attempts && a.Phase == b.Phase {
			emit("status")
		}
	case spec.KindRoute:
		a, b := eventStates[spec.RouteStatus](before, after)
		if b.Awaiting != 0 && a.Awaiting != b.Awaiting {
			emit("canaryApprovalNeeded")
		}
		if a.Awaiting != 0 && b.Weight == a.Awaiting && b.Weight > a.Weight {
			emit("canaryApproved")
		}
		if a.Phase != b.Phase || a.Weight != b.Weight {
			switch b.Phase {
			case "observing", "gated", "measuring", "verifying", "timed":
				if b.Weight > 0 {
					emit("canaryStep")
				}
			case "promoted":
				emit("canaryPromoted")
			case "rolledBack":
				emit("canaryRolledBack")
			}
		}
	case spec.KindService:
		type rollout struct {
			Generation               uint64
			Ready, Replicas, Updated int64
			Guard                    struct {
				Generation uint64
				Result     string
			}
		}
		a, b := eventStates[rollout](before, after)
		if a.Guard.Generation != b.Guard.Generation || a.Guard.Result != b.Guard.Result {
			switch b.Guard.Result {
			case "":
				if b.Guard.Generation != 0 {
					emit("rolloutStarted")
				}
			case "ready":
				emit("rolloutReady")
			case "incomplete":
				emit("rolloutIncomplete")
			case "rolledBack":
				emit("rolledBack")
			}
		}
		if a.Generation != b.Generation || a.Ready != b.Ready || a.Replicas != b.Replicas || a.Updated != b.Updated {
			emit("status")
		}
	case spec.KindPool, spec.KindWorkflow, spec.KindSchedule:
		type counts struct {
			Desired, Nodes         int64
			Runs, Pending, Running int64
			Last, LastPhase        string
		}
		if a, b := eventStates[counts](before, after); a != b {
			emit("status")
		}
	}
}

func eventStates[T any](before, after *spec.Object) (T, T) {
	var a, b T
	// Never infer a transition from a partial decode of a newer status.
	if len(before.Status) != 0 && json.Unmarshal(before.Status, &a) != nil ||
		len(after.Status) != 0 && json.Unmarshal(after.Status, &b) != nil {
		var zero T
		return zero, zero
	}
	return a, b
}
