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

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

// Only object references, counts and locally composed diagnostics go into
// either output. Even a status message can contain a command's output.
type doctorReport struct {
	OK          bool            `json:"ok"`
	ReadyVoters int             `json:"readyVoters"`
	Voters      int             `json:"voters"`
	Quorum      int             `json:"quorum"`
	ReadyNodes  int             `json:"readyNodes"`
	Nodes       int             `json:"nodes"`
	Findings    []doctorFinding `json:"findings"`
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
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	format := fs.String("o", "", "output format: json (default: text)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || (*format != "" && *format != "json") {
		return errors.New("usage: nothing doctor [-o json]")
	}

	r := doctorReport{Findings: []doctorFinding{}}
	if err := r.inspect(ctx, c); err != nil {
		return err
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

// Keep the HTTP status (including main's 401 hint), not the response
// body or a transport error containing a URL.
func doctorReadError(what string, err error) error {
	return diagnosticReadError("doctor", what, err)
}

func diagnosticReadError(cmd, what string, err error) error {
	msg := cmd + ": could not read " + what
	var ae *api.Error
	if errors.As(err, &ae) {
		return &api.Error{Status: ae.Status, Message: msg}
	}
	return errors.New(msg)
}

func (r *doctorReport) inspect(ctx context.Context, c *api.Client) error {
	var st struct {
		Peers    []string
		Leader   string
		CaughtUp *bool `json:"caught_up"`
	}
	if _, err := c.Get(ctx, "/v1/status", &st); err != nil {
		return doctorReadError("Raft status", err)
	}
	nodes, err := resilienceList[spec.NodeSpec, spec.NodeStatus](ctx, c, spec.KindNode)
	if err != nil {
		return doctorReadError("nodes", err)
	}
	r.checkNodes(nodes, st.Peers, st.Leader)
	if st.CaughtUp != nil && !*st.CaughtUp {
		r.add("readiness", "Raft", "answering server has not caught up")
	}

	services, err := resilienceList[spec.ServiceSpec, spec.ServiceStatus](ctx, c, spec.KindService)
	if err != nil {
		return doctorReadError("services", err)
	}
	for _, s := range services {
		r.checkService(s, nodes)
	}

	jobs, err := resilienceList[struct{}, spec.JobStatus](ctx, c, spec.KindJob)
	if err != nil {
		return doctorReadError("jobs", err)
	}
	for _, j := range jobs {
		if j.Status.Generation != j.Generation {
			continue
		}
		if j.Status.Phase == spec.JobFailed {
			r.add("workload", j.Ref(), "failed")
		} else if !j.Status.Done() && doctorUnplaced(j.Status.Message) {
			r.add("unplaced", j.Ref(), "no node fits")
		}
	}

	type instanceSpec struct{ Desired string }
	instances, err := resilienceList[instanceSpec, spec.InstanceStatus](ctx, c, spec.KindInstance)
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
	return nil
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
		want = eligibleNodes(s, nodes)
	}
	if doctorUnplaced(status.Message) || (s.Spec.Every && status.Replicas < want && status.Message != "") {
		r.add("unplaced", s.Ref(), "unable to place a copy")
	}
	if status.Replicas != want || status.Updated != want || status.Ready != want {
		r.add("rollout", s.Ref(), fmt.Sprintf("want %d, running %d, updated %d, ready %d", want, status.Replicas, status.Updated, status.Ready))
	}
}

func eligibleNodes(s *spec.Service, nodes map[string]*spec.Node) int {
	count := 0
	for _, n := range nodes {
		if n.Status.Ready && !n.Spec.Drain && !n.Spec.Unschedulable && s.Spec.Placement.Nodes.Matches(ctrl.NodeLabels(n)) {
			count++
		}
	}
	return count
}

// Match the scheduler messages counted by nothing_unplaced.
func doctorUnplaced(msg string) bool {
	return strings.HasPrefix(msg, "no node fits") || strings.HasPrefix(msg, "no nodes")
}

func (r *doctorReport) checkNodes(nodes map[string]*spec.Node, peers []string, leader string) {
	r.Nodes, r.Voters, r.Quorum = len(nodes), len(peers), len(peers)/2+1
	ready := make(map[string]int)
	versions := make(map[string]bool)
	for _, n := range nodes {
		s := n.Status
		if !s.Ready {
			r.add("readiness", n.Ref(), "not ready")
		} else {
			r.ReadyNodes++
			if s.Address != "" && s.Version != "supervisor-only" {
				ready[s.Address]++
			}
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
	for _, addr := range peers {
		if ready[addr] == 1 {
			r.ReadyVoters++
			delete(ready, addr)
		}
	}
	if leader == "" || !slices.Contains(peers, leader) {
		r.add("quorum", "Raft", "no elected voter reported as leader")
	}
	if r.ReadyVoters < r.Quorum {
		r.add("quorum", "Raft", "no ready majority")
	} else if r.ReadyVoters < r.Voters {
		r.add("readiness", "Raft", "not every voter matches one ready node")
	}
}
