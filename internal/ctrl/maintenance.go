package ctrl

import (
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Read the committed cursors before ordinary jobs run. A step can already
// be terminal while the controller still has to advance or fail its target.
func (v *View) maintenanceReservations() map[string]bool {
	var reserved map[string]bool
	for _, j := range v.Jobs {
		p := j.Status.Maintenance
		if p == nil || p.Target == "" || j.Status.Done() && !v.maintenanceHeld(j) {
			continue
		}
		if reserved == nil {
			reserved = make(map[string]bool)
		}
		reserved[p.Target] = true
		// A dependency check can be assigned to a different host.
		if in := v.Instances[p.Instance]; in != nil && in.Owner == j.Ref() && (!j.Status.Done() || running(in)) {
			reserved[in.Spec.Node] = true
		}
	}
	return reserved
}

// A stop request isn't a stop report. A timed-out update or accepted
// reboot can also outlive the job, even after the command has exited.
func (v *View) maintenanceHeld(j *spec.Job) bool {
	p := j.Status.Maintenance
	if p == nil {
		return false
	}
	if in := v.Instances[p.Instance]; in != nil && in.Owner == j.Ref() && running(in) {
		return true
	}
	// An idle reply can already be in flight when cancellation commits.
	if p.Stage == "restart" || p.Stage == "settle" {
		return v.Now.Before(p.Until)
	}
	m := j.Spec.Maintenance
	return (m == nil || !m.DryRun) && (p.Stage == "update" || p.Reboot) && v.Now.Before(p.Until)
}

// An issued update or reboot can still take its host down. Don't spend
// the same availability again on a drain or rollout. A check on another
// host only reserves it against other jobs, not against service stops.
func (v *View) maintenanceRisks() map[string]bool {
	var held map[string]bool
	for _, j := range v.Jobs {
		p := j.Status.Maintenance
		if p == nil || j.Spec.Maintenance != nil && j.Spec.Maintenance.DryRun || j.Status.Done() && !v.maintenanceHeld(j) {
			continue
		}
		if p.Stage == "update" && p.Instance != "" || p.Reboot {
			if held == nil {
				held = make(map[string]bool)
			}
			held[p.Target] = true
		}
	}
	return held
}

// The whole host can go away, including several replicas of one service.
func (v *View) maintenanceBudget(target string) string {
	for _, ref := range sorted(v.budgets) {
		b := v.budgets[ref]
		left := b.available
		if !b.held[target] {
			for _, in := range v.owned(ref) {
				if in.Spec.Node == target && b.protects(v, in) {
					left--
				}
			}
		}
		if left < b.service.Spec.MinAvailable {
			return fmt.Sprintf("%s minAvailable %d blocks maintenance on %s (%d would remain)", ref, b.service.Spec.MinAvailable, target, left)
		}
	}
	return ""
}

// Even manual starts and unrelated schedules share one maintenance slot.
// Pick once per tick, before processing any cancellations or completions.
func maintenanceOwner(v *View, names []string) string {
	first := ""
	for _, name := range names {
		j := v.Jobs[name]
		if j.Spec.Maintenance == nil {
			continue
		}
		if j.Status.Done() {
			if v.maintenanceHeld(j) {
				return name
			}
			continue
		}
		if j.Status.Phase == spec.JobRunning {
			return name
		}
		if first == "" {
			first = name
		}
	}
	return first
}

func (v *View) maintain(j *spec.Job, owner string) {
	st := j.Status
	if st.Done() && st.Generation == j.Generation {
		return
	}
	p := spec.MaintenanceStatus{Until: j.Created.Add(j.Spec.Maintenance.Window.D()), Since: v.Now}
	if st.Maintenance != nil {
		p = *st.Maintenance
	}
	if p.Since.IsZero() {
		p.Since = v.Now
	}
	st.Maintenance = &p
	var err error
	switch {
	case st.Generation != 0 && st.Generation != j.Generation:
		err = fmt.Errorf("maintenance jobs are single use; start a new job")
	case owner != j.Name:
		err = fmt.Errorf("maintenance already active: %s", owner)
	case !v.Now.Before(p.Until):
		err = fmt.Errorf("maintenance window closed")
	default:
		if st.Started.IsZero() {
			st.Started = v.Now
		}
		st.Phase = spec.JobRunning
		if j.Spec.Maintenance.SupervisorVersion != "" {
			err = v.advanceFleet(j, &st)
		} else {
			err = v.advanceMaintenance(j, &st)
		}
	}
	st.Generation = j.Generation
	if err != nil {
		for _, in := range v.owned(j.Ref()) {
			if live(in) {
				v.stop(in, "maintenance failed")
			}
		}
		st.Phase, st.Finished, st.Message = spec.JobFailed, v.Now, strings.TrimSpace(p.Target+" "+p.Stage+" "+err.Error())
	}
	if !reflect.DeepEqual(st, j.Status) {
		// A lost CAS on the cursor must not leave an untracked reboot command.
		v.Atomic = true
		j.Status = st
		save(v, j)
	}
}

// Steps point at one specific instance. Never infer success from the absence
// of an instance or retry a destructive step after losing its result.
func (v *View) advanceMaintenance(j *spec.Job, st *spec.JobStatus) error {
	m, p := j.Spec.Maintenance, st.Maintenance
	if p.Instance != "" {
		in := v.Instances[p.Instance]
		if in == nil || in.Owner != j.Ref() || in.Spec.Generation != j.Generation {
			return fmt.Errorf("lost assignment %s", p.Instance)
		}
		if running(in) {
			if v.Now.Sub(in.Created) > in.Spec.Deadline.D()+v.TTL {
				return fmt.Errorf("%s timed out", in.Name)
			}
			return nil
		}
		if err := finishMaintenanceStep(m, p, in); err != nil {
			return err
		}
		p.Instance = ""
		p.Since = v.Now
		if p.Stage == "update" || p.Stage == "reboot" {
			p.Since = in.Status.Finished
		}
	}
	primary, why := v.maintenanceHealth(j)
	if p.Reboot && p.Stage == "verify" && v.Now.Sub(p.Since) < v.TTL {
		why = "waiting for reboot"
	}
	if why == "" && p.Stage == "complete" {
		*p = spec.MaintenanceStatus{Until: p.Until, Since: v.Now, Completed: append(slices.Clone(p.Completed), p.Target)}
		if len(p.Completed) == len(m.Nodes) {
			st.Phase, st.Finished, st.Message = spec.JobSucceeded, v.Now, ""
			return nil
		}
	}
	if why == "" && !m.DryRun && len(v.budgets) > 0 {
		switch p.Stage {
		case "":
			why = v.maintenanceBudget(v.nextTarget(m, p, primary))
		case "preflight", "pre-reboot", "update", "reboot":
			why = v.maintenanceBudget(p.Target)
			// Run a fresh check after the allowance recovers.
			if why != "" && p.Stage == "update" {
				p.Stage = "preflight"
			} else if why != "" && p.Stage == "reboot" {
				p.Stage = "pre-reboot"
			}
		}
	}
	if why != "" {
		if v.Now.Sub(p.Since) >= m.Recovery.D() {
			return fmt.Errorf("recovery timed out: %s", why)
		}
		st.Message = strings.TrimSpace(p.Target + " " + p.Stage + " waiting: " + why)
		return nil
	}
	// Don't act on checks from a former primary or before a health outage.
	if p.Stage == "update" || p.Stage == "reboot" {
		if p.Target == primary && v.nextTarget(m, p, primary) != primary {
			return fmt.Errorf("target became primary; check ordering")
		}
		if p.Since.IsZero() || v.Now.Sub(p.Since) > v.TTL || p.CheckedBy != primary && primary != "" {
			return fmt.Errorf("stale health check")
		}
	}
	if p.Stage == "" {
		p.Target = v.nextTarget(m, p, primary)
		p.Stage = "preflight"
	}
	limit := min(m.Recovery.D(), j.Spec.Deadline.D())
	need := time.Duration(0)
	host := p.Target
	switch p.Stage {
	case "preflight", "pre-reboot", "postflight":
		if primary != "" {
			host = primary
		}
	case "update":
		limit = j.Spec.Deadline.D()
		need = limit + m.Recovery.D()
	case "reboot":
		need = m.Recovery.D()
	case "verify":
	default:
		return fmt.Errorf("unknown stage")
	}
	if !v.Now.Add(need).Before(p.Until) {
		return fmt.Errorf("not enough time left in window")
	}
	tmpl := j.Spec.Template
	tmpl.Env = copyMap(tmpl.Env)
	if tmpl.Env == nil {
		tmpl.Env = spec.StringMap{}
	}
	tmpl.Env["NOTHING_MAINTENANCE"] = p.Stage
	tmpl.Env["NOTHING_TARGET"] = p.Target
	tmpl.Env["NOTHING_BOOT_ID"] = p.BootID
	tmpl.Env["NOTHING_DRY_RUN"] = strconv.FormatBool(m.DryRun)
	// Helpers must refuse late dispatches (for example a stale watch after a partition).
	expires := v.Now.Add(v.TTL)
	if expires.After(p.Until) {
		expires = p.Until
	}
	tmpl.Env["NOTHING_START_BY"] = expires.UTC().Format(time.RFC3339Nano)
	in := v.newInstance(spec.KindJob, j.Name, j.Generation, j.Labels, &tmpl, host, nil, "")
	in.Spec.Restart, in.Spec.Deadline = spec.RestartNever, spec.Duration(limit)
	save(v, in)
	p.Instance = in.Name
	st.Attempts++
	st.Message = p.Target + " " + p.Stage + " (" + in.Name + ")"
	return nil
}

var bootID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)

func finishMaintenanceStep(m *spec.Maintenance, p *spec.MaintenanceStatus, in *spec.Instance) error {
	s := in.Status
	// A reboot may interrupt its own report. Only verify can prove it happened.
	interrupted := p.Stage == "reboot" && (s.Phase == spec.PhaseLost || s.Phase == spec.PhaseStopped)
	if s.Phase != spec.PhaseSucceeded && !interrupted {
		return fmt.Errorf("%s %s: %s", in.Name, s.Phase, s.Message)
	}
	switch p.Stage {
	case "preflight":
		p.CheckedBy = in.Spec.Node
		p.Stage = "update"
	case "update":
		id, flag := s.Outputs["bootID"], s.Outputs["reboot"]
		if !bootID.MatchString(id) || (flag != "true" && flag != "false") {
			return fmt.Errorf("%s: expected bootID and reboot=true|false", in.Name)
		}
		p.BootID, p.Reboot = id, flag == "true" && !m.DryRun
		p.Stage = "verify"
		if p.Reboot {
			p.Stage = "pre-reboot"
		}
	case "pre-reboot":
		p.CheckedBy = in.Spec.Node
		p.Stage = "reboot"
	case "reboot":
		p.Stage = "verify"
	case "verify":
		id := s.Outputs["bootID"]
		if !bootID.MatchString(id) || (id != p.BootID) != p.Reboot {
			return fmt.Errorf("%s: boot ID did not match reboot=%t", in.Name, p.Reboot)
		}
		p.Stage = "postflight"
	case "postflight":
		p.Stage = "complete"
	default:
		return fmt.Errorf("unknown stage")
	}
	return nil
}

// First the canary, then prefer non-primaries and within each group
// followers. Recompute from live roles, not the order at job creation.
func (v *View) nextTarget(m *spec.Maintenance, p *spec.MaintenanceStatus, primary string) string {
	if len(p.Completed) == 0 {
		return m.Nodes[0]
	}
	best, score := "", 4
	for _, name := range m.Nodes {
		if slices.Contains(p.Completed, name) {
			continue
		}
		rank := 0
		if name == primary {
			rank += 2
		}
		if v.Nodes[name].Status.Address == v.Leader {
			rank++
		}
		if rank < score {
			best, score = name, rank
		}
	}
	return best
}

func (v *View) maintenanceHealth(j *spec.Job) (primary, why string) {
	m := j.Spec.Maintenance
	if v.HealthyVoters != m.Voters {
		return "", "Raft voters not healthy"
	}
	for _, name := range m.Nodes {
		n := v.Nodes[name]
		if v.TenantWorkers[name] != "" {
			return "", "reserved tenant worker " + name
		}
		if n == nil {
			return "", "missing node " + name
		}
		if !v.Seen[name].After(v.LeaderSince) {
			return "", "waiting for heartbeat from " + name
		}
		if r := v.fits(n, &j.Spec.Template); r != "" {
			return "", name + ": " + r
		}
	}
	for _, name := range sorted(v.Services) {
		svc := v.Services[name]
		want := svc.Spec.ReplicaCount()
		if svc.Spec.Every {
			want = 0
			for _, n := range v.Nodes {
				if v.TenantWorkers[n.Name] == v.TenantOwners[svc.Ref()] && schedulable(n) && svc.Spec.Placement.Nodes.Matches(NodeLabels(n)) {
					want++
				}
			}
		}
		if svc.Status.Ready != want || svc.Status.Updated != want || svc.Status.Replicas != want || !v.atRest(svc, 0) {
			return "", svc.Ref() + " not settled"
		}
		if name == m.PrimaryService {
			for _, in := range v.owned(svc.Ref()) {
				if live(in) && slices.Contains(in.Status.Roles, "primary") {
					if primary != "" {
						return "", "multiple primaries"
					}
					primary = in.Spec.Node
				}
			}
		}
	}
	if m.PrimaryService != "" && !slices.Contains(m.Nodes, primary) {
		return "", "no primary in inventory for " + m.PrimaryService
	}
	for _, name := range v.instanceNames() {
		in := v.Instances[name]
		if running(in) && strings.HasPrefix(in.Owner, "Job/") && slices.Contains(m.Nodes, in.Spec.Node) {
			return "", in.Owner + " running"
		}
	}
	return primary, ""
}
