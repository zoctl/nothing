package ctrl

import (
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// A fleet Job runs no commands. The committed target is the only node
// allowed to leave, even if the leader changes during its restart.
func (v *View) advanceFleet(j *spec.Job, st *spec.JobStatus) error {
	m, p := j.Spec.Maintenance, st.Maintenance
	why := v.fleetHealth(j, p)
	if why == "" && p.Target == "" {
		p.Target = v.nextTarget(m, p, "")
		p.Stage, p.Since = "restart", v.Now
	}
	if p.Stage == "settle" && (why != "" || !p.Since.After(v.LeaderSince) || v.Nodes[p.Target].Status.SupervisorVersion != m.SupervisorVersion) {
		p.Stage, p.Since = "restart", v.Now
	}
	if why == "" {
		n := v.Nodes[p.Target]
		v.CheckPlacementIndex = true
		for _, name := range m.Nodes {
			v.pinNode(name)
		}
		switch {
		case n.Status.SupervisorVersion != m.SupervisorVersion:
			why = spec.UpgradeStatus(n)
			if !v.noAssignments(n.Name) {
				why = "unfinished or lost assignments"
			}
		case p.Stage != "settle":
			p.Stage, p.Since = "settle", v.Now
			why = "checking new supervisor"
		case v.Now.Sub(p.Since) < max(v.TTL, m.Recovery.D()) || !v.Seen[n.Name].After(p.Since):
			why = "checking new supervisor"
		default:
			*p = spec.MaintenanceStatus{Until: p.Until, Since: v.Now, Completed: append(slices.Clone(p.Completed), n.Name)}
			st.Message = ""
			if len(p.Completed) == len(m.Nodes) {
				st.Phase, st.Finished = spec.JobSucceeded, v.Now
			}
			return nil
		}
	}
	st.Message = why
	if p.Target != "" {
		st.Message = p.Target + ": " + why
	}
	return nil
}

func (v *View) fleetHealth(j *spec.Job, p *spec.MaintenanceStatus) string {
	if _, why := v.maintenanceHealth(j); why != "" {
		return why
	}
	target := j.Spec.Maintenance.SupervisorVersion
	for _, name := range j.Spec.Maintenance.Nodes {
		n := v.Nodes[name]
		if (v.BeatVersions != nil || v.LeaderTerm != 0) && (n.Version == 0 || v.BeatVersions[name] != n.Version) {
			return name + ": waiting for confirmed heartbeat"
		}
		s := n.Status
		if !s.FleetOnly {
			return name + ": fleet mode required"
		}
		if v.Seen[name].After(v.Now) || v.Now.Sub(v.Seen[name]) >= v.TTL || s.Version != target || s.InstalledVersion != target || s.SupervisorVersion == "" {
			return name + ": waiting for fresh control, installed and supervisor versions"
		}
		if s.SupervisorVersion != target && slices.Contains(p.Completed, name) {
			return name + ": completed supervisor changed version"
		}
	}
	return ""
}

// FleetExit rechecks the gates on the leader's read after a quorum barrier.
// An older server's ordinary idle reply cannot authorize a fleet restart.
func (v *View) FleetExit(name, target string) bool {
	if !spec.ValidVersionLabel(target) || v.incomplete || v.TTL <= 0 {
		return false
	}
	j := v.Jobs[maintenanceOwner(v, sorted(v.Jobs))]
	if j == nil || j.Spec.Cancel || j.Status.Phase != spec.JobRunning || j.Generation != j.Status.Generation {
		return false
	}
	m, p := j.Spec.Maintenance, j.Status.Maintenance
	if m == nil || m.SupervisorVersion != target || p == nil || p.Stage != "restart" || p.Target != name ||
		!slices.Contains(m.Nodes, name) || !v.Now.Add(3*time.Second).Add(max(v.TTL, m.Recovery.D())).Before(p.Until) {
		return false
	}
	return v.fleetHealth(j, p) == "" && v.Nodes[name].Status.SupervisorVersion != target && v.noAssignments(name)
}
