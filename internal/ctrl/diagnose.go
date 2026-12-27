package ctrl

import (
	"fmt"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// NodeCapacity counts claims, not live use. Zero means unknown for CPU
// and memory, no offer for disk and IOPS. Missing nodes can still have claims.
type NodeCapacity struct {
	Node           string   `json:"node"`
	State          string   `json:"state"`
	Maintenance    bool     `json:"reservedForMaintenance"`
	CPU            int      `json:"cpu"`
	ReservedCPU    int      `json:"reservedCPU"`
	Memory         int      `json:"memory"`
	ReservedMemory int      `json:"reservedMemory"`
	Disk           int32    `json:"disk"`
	ReservedDisk   int64    `json:"reservedDisk"`
	IOPS           int32    `json:"iops"`
	ReservedIOPS   int64    `json:"reservedIOPS"`
	FreePorts      int      `json:"freeDynamicPorts"`
	Pressure       []string `json:"pressure,omitempty"`
}

func (v *View) claims() map[string]*held {
	on := make(map[string]*held, len(v.Nodes))
	for name := range v.Nodes {
		on[name] = &held{}
	}
	for _, in := range v.Instances {
		if !holds(in) {
			continue
		}
		name := in.Spec.Node
		if on[name] == nil {
			on[name] = &held{}
		}
		on[name].add(in, "")
	}
	return on
}

func (v *View) Capacity() []NodeCapacity {
	reserved := v.maintenanceReservations()
	on := v.claims()
	rows := make([]NodeCapacity, 0, len(on))
	for _, name := range sorted(on) {
		h := on[name]
		row := NodeCapacity{Node: name, State: "missing", Maintenance: reserved[name], ReservedCPU: h.cpu, ReservedMemory: h.mem}
		row.ReservedDisk, row.ReservedIOPS = h.disk, h.iops
		if n := v.Nodes[name]; n != nil {
			row.CPU, row.Memory = n.Status.CPU, n.Status.Memory
			row.Disk, row.IOPS = n.Status.Disk, n.Status.IOPS
			for _, key := range spec.PressureConditions {
				if state, ok := n.Status.Pressure[key]; ok {
					if state != "clear" && state != "high" {
						state = "unknown"
					}
					row.Pressure = append(row.Pressure, key+"="+state)
				}
			}
			switch {
			case !n.Status.Ready:
				row.State = "not ready"
			case n.Spec.Drain:
				row.State = "draining"
			case n.Spec.Unschedulable:
				row.State = "cordoned"
			case n.Status.WorkspaceRun != "":
				row.State = "workspace " + n.Status.WorkspaceRun
			case n.Status.RecoveryOnly:
				row.State = "recovery only"
			default:
				row.State = "ready"
			}
			row.FreePorts = PortMax - PortMin + 1
			for p := range h.ports {
				if p >= PortMin && p <= PortMax {
					row.FreePorts--
				}
			}
		}
		rows = append(rows, row)
	}
	return rows
}

// NodeFit is either the first rejection, the one-based rank among nodes
// that fit, or (for every) an unranked fit or an existing assignment.
type NodeFit struct {
	Node     string `json:"node"`
	Rejected string `json:"rejected,omitempty"`
	Hint     string `json:"hint,omitempty"`
	Rank     int    `json:"rank,omitempty"`
	Assigned bool   `json:"assigned,omitempty"`
}

// Report only the first blocker, not a promise that clearing it is enough.
func rejection(n *spec.Node, t *spec.Template, h *held, reason string) NodeFit {
	f := NodeFit{Node: n.Name, Rejected: reason}
	switch {
	case reason == "not enough cpu":
		f.Hint = fmt.Sprintf("short by %d millicores; check reservations and node size", h.cpu+t.Resources.CPU-n.Status.CPU)
	case reason == "not enough memory":
		f.Hint = fmt.Sprintf("short by %d MiB; check reservations and node size", h.mem+t.Resources.Memory-n.Status.Memory)
	case reason == "not enough disk":
		f.Hint = fmt.Sprintf("short by %d MiB; check disk offer and reservations", h.disk+int64(t.Resources.Disk)-int64(n.Status.Disk))
	case reason == "not enough iops":
		f.Hint = fmt.Sprintf("short by %d IOPS; check iops offer and reservations", h.iops+int64(t.Resources.IOPS)-int64(n.Status.IOPS))
	case reason == "not ready":
		f.Hint = "check agent health and connectivity"
	case reason == "cordoned":
		f.Hint = "check the drain or cordon before accepting new work"
	case reason == "labels don't match":
		f.Hint = "compare placement.nodes with the node labels"
	case strings.HasSuffix(reason, "Pressure unknown"):
		f.Hint = "check Linux agent pressure settings and sample availability"
	case strings.HasSuffix(reason, "Pressure high"):
		f.Hint = "reduce pressure or add a node below its threshold"
	case reason == waitingForPlacement:
		f.Hint = "wait for this leader to hear from the node"
	case strings.HasPrefix(reason, "reserved for workspace "):
		f.Hint = "check the reservation; only the matching Run name and UID can use this worker"
	case reason == "workspace grant not checked in this report":
		f.Hint = "check the Run and its worker grant on the leader"
	case reason == "workspace run not active here":
		f.Hint = "check the Run's UID, phase and assigned node"
	case reason == "requires a dedicated worker":
		f.Hint = "check the Run's worker claim and provision a worker if unclaimed"
	case reason == "worker credential unavailable":
		f.Hint = "check the worker's enrollment and expiry on the leader"
	case reason == "one per node":
		f.Hint = "add another matching node"
	case strings.HasPrefix(reason, "topology "):
		f.Hint = "add capacity in a less populated domain"
	case strings.HasPrefix(reason, "missing or unlisted topology label "):
		f.Hint = "compare the node label with placement.topology values"
	case strings.HasPrefix(reason, "failure domain "):
		f.Hint = "use a node in a different failure domain"
	case strings.HasPrefix(reason, "missing failure domain label "):
		f.Hint = "check the node's failure domain label"
	case reason == recoveryReserved:
		f.Hint = "use a general node for work other than lost Service replicas"
	case reason == "reserved for maintenance":
		f.Hint = "wait for maintenance to release this host"
	case reason == "waiting for node loss to commit":
		f.Hint = "check quorum and node health"
	case strings.HasPrefix(reason, "port "):
		f.Hint = "check existing claims or request a dynamic port"
	case reason == "no free ports":
		f.Hint = "free ports in the dynamic range"
	case strings.HasPrefix(reason, "no volume "):
		f.Hint = "check the agent's volume configuration"
	case strings.HasPrefix(reason, "no "):
		f.Hint = "check the agent's available runtimes"
	}
	return f
}

// ExplainPlacement considers one more copy, not whether the controller
// wants one. Existing stable ordinals are never candidates for relocation.
func (v *View) ExplainPlacement(owner string, t *spec.Template, every bool) []NodeFit {
	var reserved map[string]bool
	if strings.HasPrefix(owner, spec.KindJob+"/") {
		reserved = v.maintenanceReservations()
	}
	fits := make([]NodeFit, 0, len(v.Nodes))
	if !every {
		trace := make(map[string]NodeFit, len(v.Nodes))
		recovery := false
		if name, ok := strings.CutPrefix(owner, spec.KindService+"/"); ok {
			s := v.Services[name]
			recovery = s != nil && pendingRecovery(s) > 0
		}
		v.rankPlacement(owner, t, reserved, recovery, trace)
		for _, name := range sorted(trace) {
			fits = append(fits, trace[name])
		}
		return fits
	}
	// Every checks each host independently. Don't reject an existing copy
	// because it holds its own ports or memory.
	assigned := map[string]bool{}
	usage := v.claims()
	for _, in := range v.Instances {
		if in.Owner == owner && running(in) {
			assigned[in.Spec.Node] = true
		}
	}
	for _, name := range sorted(v.Nodes) {
		f := NodeFit{Node: name, Assigned: assigned[name]}
		switch {
		case v.TenantWorkers[name] != v.TenantOwners[owner]:
			f = rejection(v.Nodes[name], t, usage[name], "outside tenant placement")
		case f.Assigned:
		case reserved[name]:
			f = rejection(v.Nodes[name], t, usage[name], "reserved for maintenance")
		default:
			if reason := v.fitsOnNode(v.Nodes[name], t, false, func() *held { return usage[name] }); reason != "" {
				f = rejection(v.Nodes[name], t, usage[name], reason)
			}
		}
		fits = append(fits, f)
	}
	return fits
}
