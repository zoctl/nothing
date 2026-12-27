package ctrl

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// jobs runs each job to success, retrying a failed try after a backoff
// that doubles each time. Applying a job with a new spec runs it again.
// Every runs it once on each node that fits.
func jobs(v *View) {
	names := sorted(v.Jobs)
	// The highest priority first, to take the room there is.
	sort.SliceStable(names, func(a, b int) bool { return v.Jobs[names[a]].Spec.Priority > v.Jobs[names[b]].Spec.Priority })
	// Place ordinary jobs first so the maintenance gate sees all their assignments.
	sort.SliceStable(names, func(a, b int) bool {
		return v.Jobs[names[a]].Spec.Maintenance == nil && v.Jobs[names[b]].Spec.Maintenance != nil
	})
	busy := maintenanceOwner(v, names)
	reserved := v.maintenanceReservations()
	for _, name := range names {
		j := v.Jobs[name]
		if j.Spec.Cancel {
			v.cancelJob(j)
			continue
		}
		if j.Spec.Maintenance != nil {
			v.maintain(j, busy)
			continue
		}
		// Replacing a maintenance spec must not discard a live reservation.
		if v.maintenanceHeld(j) {
			continue
		}
		st := j.Status
		if st.Generation != j.Generation {
			st = spec.JobStatus{Generation: j.Generation, Phase: spec.JobPending}
		}
		var tries []*spec.Instance
		stopping := false
		for _, in := range v.owned(j.Ref()) {
			if in.Spec.Generation == j.Generation {
				tries = append(tries, in)
			} else if running(in) {
				stopping = true
				if live(in) {
					v.stop(in, "job changed")
				}
			}
		}
		if !st.Done() && !(stopping && j.Spec.Parallel > 0) {
			if j.Spec.Every {
				v.jobEvery(j, tries, &st, reserved)
			} else {
				v.jobOnce(j, tries, nil, &st, reserved)
			}
		}
		if st != j.Status {
			j.Status = st
			save(v, j)
		}
	}
}

// cancelJob stops j's tries; it ends cancelled unless it had ended.
func (v *View) cancelJob(j *spec.Job) {
	if p := j.Status.Maintenance; p != nil && !j.Status.Done() {
		// Don't interrupt a package transaction. Cancellation prevents the next step.
		if in := v.Instances[p.Instance]; p.Stage == "update" && in != nil && in.Owner == j.Ref() && running(in) && v.Now.Sub(in.Created) < in.Spec.Deadline.D()+v.TTL {
			return
		}
		v.Atomic = true
	}
	for _, in := range v.owned(j.Ref()) {
		if live(in) {
			v.stop(in, "job cancelled")
		}
	}
	st := j.Status
	if !st.Done() {
		st.Phase, st.Finished, st.Message = spec.JobCancelled, v.Now, "cancelled"
	}
	st.Generation = j.Generation
	if st != j.Status {
		j.Status = st
		save(v, j)
	}
}

// jobOnce moves one run of j (on node, when not nil) along and reports
// its phase into st.
func (v *View) jobOnce(j *spec.Job, tries []*spec.Instance, node *spec.Node, st *spec.JobStatus, reserved map[string]bool) {
	var last *spec.Instance
	st.Attempts = len(tries)
	for _, in := range tries {
		if in.Status.Phase == spec.PhaseSucceeded {
			st.Phase, st.Finished, st.Message = spec.JobSucceeded, in.Status.Finished, ""
			return
		}
		if running(in) {
			if in.Status.Phase == spec.PhaseRunning {
				st.Phase = spec.JobRunning
			}
			return
		}
		if last == nil || in.Created.After(last.Created) {
			last = in
		}
	}
	if len(tries) > j.Spec.RetryCount() {
		st.Phase, st.Finished = spec.JobFailed, v.Now
		if last != nil {
			st.Message = fmt.Sprintf("failed %d times, last: %s", len(tries), last.Status.Message)
		}
		return
	}
	if last != nil {
		wait := j.Spec.Backoff.D() << min(len(tries)-1, 10)
		if v.Now.Before(last.Status.Finished.Add(wait)) {
			st.Message = fmt.Sprintf("try %d failed (%s), next at %s", len(tries), last.Status.Message, last.Status.Finished.Add(wait).Format(time.RFC3339))
			return
		}
	}
	var name string
	var ports map[string]int
	if node != nil {
		if v.TenantWorkers[node.Name] != v.TenantOwners[j.Ref()] {
			st.Message = "outside tenant placement"
			return
		}
		if reserved[node.Name] {
			st.Message = node.Name + ": reserved for maintenance"
			return
		}
		if why := v.fits(node, &j.Spec.Template); why != "" {
			st.Message = node.Name + ": " + why
			return
		}
		name, ports = node.Name, v.ports(node.Name, &j.Spec.Template)
	} else {
		var why string
		name, ports, why = v.placeExcept(j.Ref(), &j.Spec.Template, reserved)
		if name == "" {
			st.Message = why
			return
		}
	}
	in := v.newInstance(spec.KindJob, j.Name, j.Generation, j.Labels, &j.Spec.Template, name, ports, "")
	in.Spec.Restart, in.Spec.Deadline = spec.RestartNever, j.Spec.Deadline
	save(v, in)
	if st.Started.IsZero() {
		st.Started = v.Now
	}
	st.Attempts = len(tries) + 1
	st.Message = ""
}

// jobEvery runs j on each node that fits; it's done when every one of
// them is, and failed when any ran out of tries.
func (v *View) jobEvery(j *spec.Job, tries []*spec.Instance, st *spec.JobStatus, reserved map[string]bool) {
	byNode := map[string][]*spec.Instance{}
	for _, in := range tries {
		byNode[in.Spec.Node] = append(byNode[in.Spec.Node], in)
	}
	all, done, failed, active := 0, 0, 0, 0
	st.Attempts, st.Message = 0, ""
	// Count existing work (including backoff) before admitting another
	// node. A newly eligible node may sort before the ones in flight.
	names := sorted(v.Nodes)
	if j.Spec.Parallel > 0 {
		for _, name := range sorted(byNode) {
			if v.Nodes[name] == nil {
				names = append(names, name)
			}
		}
		sort.SliceStable(names, func(a, b int) bool { return len(byNode[names[a]]) > 0 && len(byNode[names[b]]) == 0 })
	}
	for _, name := range names {
		n := v.Nodes[name]
		if v.TenantWorkers[name] != v.TenantOwners[j.Ref()] {
			continue
		}
		if len(byNode[name]) == 0 || j.Spec.Parallel == 0 {
			if !j.Spec.Placement.Nodes.Matches(NodeLabels(n)) || len(byNode[name]) == 0 && !reserved[name] && !schedulable(n) {
				continue
			}
		}
		if j.Spec.Parallel > 0 && len(byNode[name]) == 0 && (active >= j.Spec.Parallel || failed > 0) {
			break
		}
		all++
		one := spec.JobStatus{Generation: j.Generation, Started: st.Started}
		if n == nil {
			one.Attempts = len(byNode[name])
			one.Phase = spec.JobFailed
			one.Message = "node disappeared"
			for _, in := range byNode[name] {
				if in.Status.Phase == spec.PhaseSucceeded {
					one.Phase = spec.JobSucceeded
				}
			}
		} else {
			v.jobOnce(j, byNode[name], n, &one, reserved)
		}
		switch one.Phase {
		case spec.JobSucceeded:
			done++
		case spec.JobFailed:
			failed++
			st.Message = name + ": " + one.Message
		default:
			if reserved[name] && failed == 0 && one.Message != "" {
				st.Message = one.Message
			}
			// A reserved node still counts towards completion during a
			// reboot, but only a retry needs to keep its parallel slot.
			if !reserved[name] || one.Attempts > 0 {
				active++
			}
		}
		if st.Started.IsZero() {
			st.Started = one.Started
		}
		st.Attempts += one.Attempts
	}
	switch {
	case all == 0:
		st.Message = "no node fits"
	case failed > 0 && active == 0:
		st.Phase, st.Finished = spec.JobFailed, v.Now
	case done == all:
		st.Phase, st.Finished, st.Message = spec.JobSucceeded, v.Now, ""
	case st.Attempts == 0 && active == 0:
		st.Phase = spec.JobPending
	default:
		st.Phase = spec.JobRunning
	}
}

// ScheduledJob is the Job a schedule makes for a run at t.
func ScheduledJob(s *spec.Schedule, t time.Time) *spec.Job {
	labels := map[string]string{"schedule": s.Name}
	for k, val := range s.Labels {
		labels[k] = val
	}
	return &spec.Job{
		Meta: spec.Meta{Kind: spec.KindJob, Name: s.Name + "-" + strconv.FormatInt(t.Unix(), 10), Labels: labels, Owner: s.Ref()},
		Spec: s.Spec.Job,
	}
}

func schedules(v *View) {
	if len(v.Schedules) == 0 {
		return
	}
	// Every schedule's jobs, by name, as this pass found them. A
	// schedule only starts and removes jobs of its own, after it has
	// looked at them, so the lists hold for the whole pass.
	made := map[string][]*spec.Job{}
	for _, jn := range sorted(v.Jobs) {
		if j := v.Jobs[jn]; j.Owner != "" {
			made[j.Owner] = append(made[j.Owner], j)
		}
	}
	for _, name := range sorted(v.Schedules) {
		s := v.Schedules[name]
		st := s.Status
		cron, err := spec.ParseCron(s.Spec.Cron)
		if err != nil {
			st.Message = err.Error()
		} else if s.Spec.Suspend {
			st.Next, st.Message = time.Time{}, "suspended"
		} else {
			loc := s.Spec.Location()
			if st.Last.IsZero() && st.Next.IsZero() {
				st.Message = ""
				st.Next = cron.Next(v.Now.In(loc)).UTC()
			} else if st.Next.IsZero() {
				st.Next = cron.Next(v.Now.In(loc)).UTC()
			}
			if !st.Next.IsZero() && !v.Now.Before(st.Next) {
				var made1 string
				if s.Spec.Workflow != "" {
					made1, st.Message = v.fireWorkflow(s)
				} else {
					st.Message = v.fire(s, made[s.Ref()])
					made1 = ScheduledJob(s, v.Now).Name
				}
				st.Last = v.Now
				st.Next = cron.Next(v.Now.In(loc)).UTC()
				if st.Message == "" {
					st.LastJob = made1
				}
			}
		}
		// Keep the newest finished jobs, delete the rest.
		var finished []*spec.Job
		for _, j := range made[s.Ref()] {
			if j.Status.Done() {
				finished = append(finished, j)
			}
		}
		sort.Slice(finished, func(a, b int) bool { return finished[a].Created.After(finished[b].Created) })
		for i, j := range finished {
			if i >= s.Spec.KeepCount() && !v.maintenanceHeld(j) {
				remove(v, j, v.Jobs)
			}
		}
		if st != s.Status {
			s.Status = st
			save(v, s)
		}
	}
}

// fireWorkflow starts a run of s's workflow now, following the
// workflow's concurrency; it returns the run, or why there's none.
func (v *View) fireWorkflow(s *spec.Schedule) (string, string) {
	w := v.Workflows[s.Spec.Workflow]
	if w == nil {
		return "", "no workflow " + s.Spec.Workflow
	}
	cancel, err := Admit(w, v.runsOf()[w.Ref()])
	if err != nil {
		return "", "skipped " + v.Now.Format(time.RFC3339) + ": " + strings.TrimPrefix(err.Error(), ErrBusy.Error()+": ")
	}
	r, err := NewRun(w, s.Spec.Inputs, s.Ref(), v.Now, func(n string) bool { return v.Runs[n] != nil })
	if err != nil {
		return "", err.Error()
	}
	for _, c := range cancel {
		c.Spec.Cancel = true
		save(v, c)
	}
	r.Labels["schedule"] = s.Name
	v.Runs[r.Name] = r
	save(v, r)
	save(v, w)
	return r.Name, ""
}

// fire starts a run of s now, following its concurrency; it returns why
// it didn't, or "". made is the jobs s has, by name.
func (v *View) fire(s *spec.Schedule, made []*spec.Job) string {
	var active []*spec.Job
	for _, j := range made {
		if !j.Status.Done() {
			active = append(active, j)
		}
	}
	if len(active) > 0 {
		switch s.Spec.Concurrency {
		case "allow":
		case "replace":
			for _, j := range active {
				remove(v, j, v.Jobs)
			}
		default:
			return "skipped " + v.Now.Format(time.RFC3339) + ": " + active[0].Name + " still running"
		}
	}
	j := ScheduledJob(s, v.Now)
	if v.Jobs[j.Name] != nil {
		return ""
	}
	j.Status = spec.JobStatus{Phase: spec.JobPending}
	if m := j.Spec.Maintenance; m != nil && !s.Status.Next.IsZero() {
		v.Atomic = true
		// A late tick must not move maintenance into business hours.
		j.Status.Maintenance = &spec.MaintenanceStatus{Until: s.Status.Next.Add(m.Window.D())}
	}
	v.Jobs[j.Name] = j
	save(v, j)
	return ""
}
