package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/spec"
)

// Only object references, counts and locally composed diagnostics go into
// either output. Even a status message can contain a command's output.
type doctorReport struct {
	OK          bool                    `json:"ok"`
	ReadyVoters int                     `json:"readyVoters"`
	Voters      int                     `json:"voters"`
	Quorum      int                     `json:"quorum"`
	ReadyNodes  int                     `json:"readyNodes"`
	Nodes       int                     `json:"nodes"`
	Canaries    *canarySummary          `json:"canaries,omitempty"`
	DomainCheck *domainCheck            `json:"domainCheck,omitempty"`
	DNS         *roleReport             `json:"dns,omitempty"`
	Roles       expectedRoles           `json:"roles,omitempty"`
	Backup      *diagnostic.BackupPoint `json:"backup,omitempty"`
	Findings    []doctorFinding         `json:"findings"`
}

type canarySummary struct {
	Staged   int `json:"staged"`
	Promoted int `json:"promoted"`
	Awaiting int `json:"awaiting"`
}

type domainCheck struct {
	Domains  int `json:"domains"`
	Services int `json:"services"`
}

type doctorFinding struct {
	Check  string `json:"check"`
	Object string `json:"object"`
	Detail string `json:"detail"`
}

func (r *doctorReport) add(check, object, detail string) {
	r.Findings = append(r.Findings, doctorFinding{check, object, detail})
}

func doctor(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	return doctorWithProbe(ctx, out, c, args, dns.Probe)
}

func doctorWithProbe(ctx context.Context, out io.Writer, c *api.Client, args []string, probe dnsProbe) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	role := doctorRole{probe: probe}
	role.flags(fs)
	var roles expectedRoles
	fs.Func("role-count", "check exactly N ready holders of ROLE.SERVICE=N (repeatable)", roles.parse)
	format := fs.String("o", "", "output format: json (default: text)")
	canaries := fs.Bool("canaries", false, "check staged Routes for rollback, inactive plans, changed Service revisions and expired deadlines")
	var monitor backupMonitor
	monitor.flags(fs)
	var domain string
	fs.Func("failure-domain", "check loss of any one value of a node label", func(key string) error {
		if domain != "" || !spec.ValidLabelKey(key) {
			return errors.New("provide one node label key")
		}
		domain = key
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || (*format != "" && *format != "json") {
		return errors.New("usage: nothing doctor [--canaries] [--failure-domain LABEL] [--role-count ROLE.SERVICE=N ...] [-o json] [" + roleUsage + "] [" + monitorUsage + "]")
	}
	if err := role.validate(); err != nil {
		return err
	}
	backup, err := monitor.reader(fs)
	if err != nil {
		return err
	}

	r := doctorReport{Findings: []doctorFinding{}, Roles: roles}
	if *canaries {
		r.Canaries = &canarySummary{}
	}
	if err := r.inspect(ctx, c, domain, role); err != nil {
		return err
	}
	if backup != nil {
		status := backup()
		r.Backup = status.Point
		for _, finding := range status.Findings {
			r.add("backup", "cluster", finding)
		}
	}
	slices.SortFunc(r.Findings, func(a, b doctorFinding) int {
		return cmp.Or(cmp.Compare(a.Object, b.Object), cmp.Compare(a.Check, b.Check), cmp.Compare(a.Detail, b.Detail))
	})
	r.OK = len(r.Findings) == 0
	if *format == "json" {
		if err := printJSON(out, r); err != nil {
			return err
		}
	} else {
		var text strings.Builder
		fmt.Fprintf(&text, "ready voters %d/%d (quorum %d), ready nodes %d/%d, %d findings\n", r.ReadyVoters, r.Voters, r.Quorum, r.ReadyNodes, r.Nodes, len(r.Findings))
		if s := r.Canaries; s != nil {
			fmt.Fprintf(&text, "canaries: %d staged, %d promoted, %d awaiting approval\n", s.Staged, s.Promoted, s.Awaiting)
		}
		if d := r.DomainCheck; d != nil {
			fmt.Fprintf(&text, "single-domain loss: %d domains, Raft and %d services checked\n", d.Domains, d.Services)
		}
		for _, c := range r.Roles {
			if c.Defined && c.Ready == c.Expected && c.Unconfirmed == 0 {
				fmt.Fprintf(&text, "role %s.%s: %d ready\n", c.Role, c.Service, c.Ready)
			}
		}
		if d := r.DNS; d != nil {
			fmt.Fprintf(&text, "DNS %s: %d/%d resolvers confirmed against role holder\n", d.Name, d.Matched, d.Resolvers)
		}
		if p := r.Backup; p != nil {
			fmt.Fprintf(&text, "reported backup: index %d, started %s (age %.1fs, limit %.1fs), kept %d, isolated drill %.3fs",
				p.Index, p.Started.Format(time.RFC3339), p.AgeSeconds, p.MaxAgeSeconds, p.Kept, p.DrillSeconds)
			if p.MaxDrillSeconds > 0 {
				fmt.Fprintf(&text, " (limit %.3fs)", p.MaxDrillSeconds)
			}
			text.WriteByte('\n')
			if d := p.Replacement; d != nil {
				fmt.Fprintf(&text, "replacement drill: index %d, archive age %.1fs (limit %.1fs), %d voters, %d Secrets resealed, %.3fs\n",
					d.Index, d.AgeSeconds, d.MaxAgeSeconds, d.Voters, d.SecretsResealed, d.DrillSeconds)
				if d.SeedBootSeconds > 0 {
					fmt.Fprintf(&text, "replacement seed boot and replication: %.3fs\n", d.SeedBootSeconds)
				}
			}
		}
		for _, f := range r.Findings {
			fmt.Fprintf(&text, "%s %s: %s\n", f.Check, f.Object, f.Detail)
		}
		if _, err := io.WriteString(out, text.String()); err != nil {
			return err
		}
	}
	if !r.OK {
		return errors.New("doctor found cluster health problems")
	}
	return nil
}

func doctorReadError(what string, err error) error {
	return diagnostic.ReadError("doctor", what, err)
}

func (r *doctorReport) inspect(ctx context.Context, c *api.Client, domain string, role doctorRole) error {
	var st struct {
		Peers    []string
		Leader   string
		CaughtUp *bool `json:"caught_up"`
	}
	if _, err := c.Get(ctx, "/v1/status", &st); err != nil {
		return doctorReadError("Raft status", err)
	}
	nodes, err := diagnostic.List[spec.NodeSpec, spec.NodeStatus](ctx, c, spec.KindNode)
	if err != nil {
		return doctorReadError("nodes", err)
	}
	voters := r.checkNodes(nodes, st.Peers, st.Leader)
	if st.CaughtUp != nil && !*st.CaughtUp {
		r.add("readiness", "Raft", "answering server has not caught up")
	} else if (domain != "" || role.name != "" || r.Canaries != nil || len(r.Roles) > 0) && st.CaughtUp == nil {
		r.add("readiness", "Raft", "cannot confirm answering server has caught up")
	}

	services, err := diagnostic.List[spec.ServiceSpec, spec.ServiceStatus](ctx, c, spec.KindService)
	if err != nil {
		return doctorReadError("services", err)
	}
	for _, s := range services {
		r.checkService(s, nodes)
	}

	if r.Canaries != nil {
		routes, err := diagnostic.List[spec.RouteSpec, spec.RouteStatus](ctx, c, spec.KindRoute)
		if err != nil {
			return doctorReadError("routes", err)
		}
		r.checkCanaries(routes, services, time.Now())
	}

	jobs, err := diagnostic.List[spec.JobSpec, spec.JobStatus](ctx, c, spec.KindJob)
	if err != nil {
		return doctorReadError("jobs", err)
	}
	for _, j := range jobs {
		if j.Status.Generation != j.Generation {
			continue
		}
		if j.Status.Phase == spec.JobFailed {
			r.add("workload", j.Ref(), "failed")
		} else if !j.Status.Done() && diagnostic.Unplaced(j.Status.Message) {
			r.add("unplaced", j.Ref(), "no node fits")
		}
	}

	instances, err := diagnostic.List[spec.InstanceSpec, spec.InstanceStatus](ctx, c, spec.KindInstance)
	if err != nil {
		return doctorReadError("instances", err)
	}
	for _, in := range instances {
		// Job tries stay around after a retry succeeds. The Job above
		// owns the outcome, not any individual finished try.
		if in.Spec.Desired != spec.DesiredRun || (in.Status.Terminal() && strings.HasPrefix(in.Owner, spec.KindJob+"/")) {
			continue
		}
		switch in.Status.Phase {
		case spec.PhaseFailed, spec.PhaseLost, spec.PhaseStopped, spec.PhasePending:
			r.add("workload", in.Ref(), "wanted but "+in.Status.Phase)
		case spec.PhaseSucceeded:
			// Completed work is not a readiness failure.
		default:
			if !in.Status.Ready {
				r.add("workload", in.Ref(), "wanted but not ready")
			}
		}
	}
	if domain != "" {
		v := ctrl.View{Now: time.Now(), Nodes: nodes, Services: services, Jobs: jobs, Instances: instances}
		d := v.DomainLoss(domain, voters, r.Quorum)
		r.DomainCheck = &domainCheck{Domains: d.Domains, Services: d.Services}
		if d.Unlabeled != 0 {
			r.add("failure-domain", "cluster", fmt.Sprintf("ready nodes excluded for missing label: %d", d.Unlabeled))
		}
		for _, risk := range d.Risks {
			r.add("failure-domain", risk.Object, fmt.Sprintf("worst single loss leaves %d ready, need %d", risk.Remaining, risk.Required))
		}
	}
	r.checkRoles(services, nodes, instances)
	if role.name != "" {
		role.check(ctx, r, st.CaughtUp != nil && *st.CaughtUp, nodes, services, instances)
		return ctx.Err()
	}
	return nil
}

func (r *doctorReport) checkCanaries(routes map[string]*spec.Route, services map[string]*spec.Service, now time.Time) {
	matches := func(name string, pin spec.ServiceRevision) bool {
		svc := services[name]
		return svc != nil && pin.UID != 0 && pin.Generation != 0 && svc.UID == pin.UID && svc.Generation == pin.Generation
	}
	for _, route := range routes {
		if len(route.Spec.CanarySteps) == 0 {
			continue
		}
		r.Canaries.Staged++
		ref, st := route.Ref(), route.Status
		weight, phase := spec.CanaryTraffic(route)
		switch phase {
		case "inactive":
			r.add("canary", ref, "no active status for this plan")
			continue
		case "rolledBack":
			r.add("canary", ref, "plan rolled back to 0% committed weight")
			continue
		case "promoted":
			r.Canaries.Promoted++
		case "timed":
			if st.Deadline.IsZero() {
				r.add("canary", ref, "missing progress deadline")
			} else if !now.Before(st.Deadline) {
				r.add("canary", ref, fmt.Sprintf("progress deadline reached at %d%% committed weight", weight))
			}
		}
		if st.Awaiting > 0 {
			r.Canaries.Awaiting++
		}
		if !matches(route.Spec.Service, st.Primary) {
			r.add("canary", ref, "primary Service missing or revision changed")
		}
		if !matches(route.Spec.CanaryService, st.Canary) {
			r.add("canary", ref, "canary Service missing or revision changed")
		}
	}
}

func (r *doctorReport) checkService(s *spec.Service, nodes map[string]*spec.Node) {
	status := s.Status
	if status.Generation != s.Generation {
		r.add("rollout", s.Ref(), fmt.Sprintf("status is for generation %d, want %d", status.Generation, s.Generation))
		return
	}
	want := s.Spec.ReplicaCount()
	if s.Spec.Every {
		// As in maintenanceHealth, count eligible nodes before checking
		// resources: a node without room is a missing copy.
		want = diagnostic.EligibleNodes(s, nodes)
	}
	if diagnostic.Unplaced(status.Message) || (s.Spec.Every && status.Replicas < want && status.Message != "") {
		r.add("unplaced", s.Ref(), "unable to place a copy")
	}
	if status.Replicas != want || status.Updated != want || status.Ready != want {
		r.add("rollout", s.Ref(), fmt.Sprintf("want %d, running %d, updated %d, ready %d", want, status.Replicas, status.Updated, status.Ready))
	}
}

func (r *doctorReport) checkNodes(nodes map[string]*spec.Node, peers []string, leader string) []string {
	r.Nodes, r.Voters, r.Quorum = len(nodes), len(peers), len(peers)/2+1
	ready := make(map[string]string)
	versions := make(map[string]bool)
	for _, n := range nodes {
		s := n.Status
		if !s.Ready {
			r.add("readiness", n.Ref(), "not ready")
		} else {
			r.ReadyNodes++
			if s.Address != "" && s.Version != "supervisor-only" {
				if _, duplicate := ready[s.Address]; duplicate {
					ready[s.Address] = ""
				} else {
					ready[s.Address] = n.Name
				}
			}
		}
		switch s.Rescue {
		case spec.RescueWaiting:
			r.add("rescue", n.Ref(), "waiting for first supervisor checkpoint")
		case spec.RescueDeferred:
			r.add("rescue", n.Ref(), "supervisor checkpoint deferred or stale; check supervisor journal")
		case spec.RescueConsumed:
			r.add("rescue", n.Ref(), "supervisor took over; drain and restart to rearm rescue")
		}
		control := s.Version
		if control == "supervisor-only" {
			r.add("readiness", n.Ref(), "supervisor running without control")
			control = ""
		}
		if control != "" {
			versions[control] = true
		}
		if control != "" && s.SupervisorVersion != "" && s.SupervisorVersion != control {
			r.add("version", n.Ref(), "supervisor differs from control")
		}
		if s.InstalledVersion != "" {
			switch {
			case control != "" && s.InstalledVersion != control:
				r.add("version", n.Ref(), "installed binary differs from control")
			case control == "" && s.SupervisorVersion != "" && s.InstalledVersion != s.SupervisorVersion:
				r.add("version", n.Ref(), "installed binary differs from supervisor")
			}
		}
	}
	if len(versions) > 1 {
		r.add("version", "cluster", fmt.Sprintf("%d control versions across nodes", len(versions)))
	}

	// Membership, not the number of nodes we could match, sets quorum.
	// A duplicate or ambiguous address must not inflate the ready count.
	var voters []string
	for _, addr := range peers {
		if name := ready[addr]; name != "" {
			voters = append(voters, name)
			delete(ready, addr)
		}
	}
	r.ReadyVoters = len(voters)
	if leader == "" || !slices.Contains(peers, leader) {
		r.add("quorum", "Raft", "no elected voter reported as leader")
	}
	if r.ReadyVoters < r.Quorum {
		r.add("quorum", "Raft", "no ready majority")
	} else if r.ReadyVoters < r.Voters {
		r.add("readiness", "Raft", "not every voter matches one ready node")
	}
	return voters
}
