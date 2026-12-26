package store

import (
	"encoding/json"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// Use the same allowlist for replay and snapshot restore. Never retain an
// agent's message, a free-form stop reason or a maintenance command's output.
func (e *ClusterEvent) filterDecision(kind string) {
	decision, node := e.Decision, e.Node
	e.Decision, e.Node = "", ""
	switch {
	case kind == spec.KindNode && e.Type == "spec":
		switch decision {
		case "drain", "cordon", "enable":
			e.Decision = decision
		}
		return
	case kind == spec.KindInstance && e.Type == "created":
		if decision == "placed" {
			e.Decision = decision
		}
	case kind == spec.KindInstance && e.Type == "spec":
		switch decision {
		case "placed", "stop", "drain", "nodeDown", "preempt", "replace", "scaleDown", "move", "cancelMove", "ineligible", "ownerDeleted", "jobChanged", "jobCancelled", "maintenanceFailed":
			e.Decision = decision
		}
	case kind == spec.KindInstance && e.Type == "restarted":
		switch decision {
		case "exit", "oomObserved", "inputsChanged", "liveness":
			e.Decision = decision
		}
	case kind == spec.KindJob && e.Type == "maintenance":
		switch decision {
		case "preflight", "update", "pre-reboot", "reboot", "verify", "postflight", "restart", "settle":
			e.Decision = decision
		}
	}
	if e.Decision != "" && spec.ValidName(node, 63) == nil {
		e.Node = node
	} else {
		e.Decision = ""
	}
}

func (e *ClusterEvent) decision(before, o *spec.Object) {
	switch o.Kind {
	case spec.KindNode:
		var a, b spec.NodeSpec
		if e.Type != "spec" || json.Unmarshal(before.Spec, &a) != nil || json.Unmarshal(o.Spec, &b) != nil || a == b {
			return
		}
		switch {
		case b.Drain:
			e.Decision = "drain"
		case b.Unschedulable:
			e.Decision = "cordon"
		default:
			e.Decision = "enable"
		}
	case spec.KindInstance:
		var in struct{ Node, Desired, Reason string }
		if (e.Type != "created" && e.Type != "spec" && e.Type != "restarted") || json.Unmarshal(o.Spec, &in) != nil {
			return
		}
		switch {
		case e.Type == "restarted":
			var st struct{ RestartCause string }
			if json.Unmarshal(o.Status, &st) == nil {
				e.Decision = st.RestartCause
			}
		case in.Desired == spec.DesiredRun:
			var old struct{ Node, Desired string }
			if before == nil || json.Unmarshal(before.Spec, &old) == nil && (old.Node != in.Node || old.Desired != in.Desired) {
				e.Decision = "placed"
			}
		case in.Desired == spec.DesiredStop && e.Type == "spec":
			e.Decision = stopDecision(in.Reason)
		}
		e.Node = in.Node
	case spec.KindJob:
		if e.Type != "maintenance" {
			return
		}
		type status struct {
			Maintenance struct{ Target, Stage, Instance string }
		}
		a, b := eventStates[status](before, o)
		prev, p := a.Maintenance, b.Maintenance
		if p.Stage == "restart" || p.Stage == "settle" {
			// Fleet upgrades have no Instance. Record changes to the committed
			// target or stage, not repeated health checks or timer resets.
			if p.Instance != "" || p.Target == "" || (p.Target == prev.Target && p.Stage == prev.Stage) {
				return
			}
			var job struct {
				Maintenance struct{ SupervisorVersion string }
			}
			if json.Unmarshal(o.Spec, &job) == nil && spec.ValidVersionLabel(job.Maintenance.SupervisorVersion) {
				e.Decision, e.Node = p.Stage, p.Target
			}
			return
		}
		// Ordinary steps can wait at a health gate. Only a new assignment
		// proves the controller dispatched a command.
		if p.Instance != "" && prev.Instance != p.Instance {
			e.Decision, e.Node = p.Stage, p.Target
		}
	}
}

func stopDecision(reason string) string {
	switch reason {
	case "node down":
		return "nodeDown"
	case "node draining":
		return "drain"
	case "scaled down":
		return "scaleDown"
	case "moved":
		return "move"
	case "rebalance cancelled":
		return "cancelMove"
	case "node no longer eligible":
		return "ineligible"
	case "owner deleted":
		return "ownerDeleted"
	case "job changed":
		return "jobChanged"
	case "job cancelled":
		return "jobCancelled"
	case "maintenance failed":
		return "maintenanceFailed"
	}
	if strings.HasPrefix(reason, "preempted for Service/") {
		return "preempt"
	}
	if strings.HasPrefix(reason, "replaced by generation ") {
		return "replace"
	}
	return "stop"
}
