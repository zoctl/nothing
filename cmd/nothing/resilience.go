package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

func resilience(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("resilience", flag.ContinueOnError)
	fail := fs.Bool("fail", false, "fail on lost quorum, unplaced replicas, no ready copy or lost service volumes")
	quorum := fs.Bool("require-quorum", false, "fail if the remaining ready voters would not form a majority")
	pairs := fs.Bool("all-pairs", false, "simulate each pair of nodes")
	var domain string
	fs.Func("lose-domain", "lose all nodes with LABEL=VALUE", func(value string) error {
		if domain != "" || value == "" {
			return errors.New("give --lose-domain once with LABEL=VALUE")
		}
		domain = value
		return nil
	})
	var lost []string
	fs.Func("lose", "comma-separated nodes to lose together (default: each in turn)", func(value string) error {
		if lost != nil {
			return errors.New("give --lose once")
		}
		for name := range strings.SplitSeq(value, ",") {
			name = strings.TrimSpace(name)
			if name == "" || slices.Contains(lost, name) {
				return fmt.Errorf("empty or repeated node %q", name)
			}
			lost = append(lost, name)
		}
		slices.Sort(lost)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return err
	}
	selectors := 0
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "lose" || f.Name == "all-pairs" || f.Name == "lose-domain" {
			selectors++
		}
	})
	key, value, _ := strings.Cut(domain, "=")
	if fs.NArg() != 0 || selectors > 1 || (selectors == 1 && !*pairs && lost == nil && (key == "" || value == "")) {
		return errors.New("usage: nothing resilience [--lose NODE,... | --all-pairs | --lose-domain LABEL=VALUE] [--fail] [--require-quorum]")
	}

	var status struct {
		Peers    []string
		CaughtUp *bool `json:"caught_up"`
	}
	if _, err := c.Get(ctx, "/v1/status", &status); err != nil {
		return err
	}
	if status.CaughtUp != nil && !*status.CaughtUp {
		return errors.New("server has not caught up")
	}
	if len(status.Peers) == 0 {
		return errors.New("no Raft voters in /v1/status")
	}
	var v ctrl.View
	var err error
	v.Nodes, err = resilienceList[spec.NodeSpec, spec.NodeStatus](ctx, c, spec.KindNode)
	if err != nil {
		return err
	}
	if len(v.Nodes) == 0 {
		return errors.New("no nodes to simulate")
	}
	names := slices.Sorted(maps.Keys(v.Nodes))
	if domain != "" {
		for _, name := range names {
			if ctrl.NodeLabels(v.Nodes[name])[key] == value {
				lost = append(lost, name)
			}
		}
		if len(lost) == 0 {
			return errors.New("no nodes in that domain")
		}
	}
	var scenarios [][]string
	if *pairs {
		if len(names) < 2 || len(names) > 128 {
			return errors.New("--all-pairs needs 2 to 128 nodes")
		}
		for i, a := range names {
			for _, b := range names[i+1:] {
				scenarios = append(scenarios, []string{a, b})
			}
		}
	} else if len(lost) == 0 {
		for _, name := range names {
			scenarios = append(scenarios, []string{name})
		}
	} else {
		for _, name := range lost {
			if v.Nodes[name] == nil {
				return fmt.Errorf("unknown node %q", name)
			}
		}
		scenarios = append(scenarios, lost)
	}
	v.Services, err = resilienceList[spec.ServiceSpec, spec.ServiceStatus](ctx, c, spec.KindService)
	if err != nil {
		return err
	}
	v.Instances, err = resilienceList[spec.InstanceSpec, spec.InstanceStatus](ctx, c, spec.KindInstance)
	if err != nil {
		return err
	}

	// Peers is the voting set; learners never count. An address we can't
	// match to a ready node still counts towards the required majority.
	byAddress := make(map[string]string)
	for name, n := range v.Nodes {
		addr := n.Status.Address
		if n.Status.Ready && n.Status.Version != "supervisor-only" && addr != "" && slices.Contains(status.Peers, addr) {
			if byAddress[addr] != "" {
				return fmt.Errorf("multiple ready nodes for voter %s", addr)
			}
			byAddress[addr] = name
		}
	}
	voters := slices.Sorted(maps.Values(byAddress))
	fmt.Fprintf(out, "ready voters (%d/%d): %s\n", len(voters), len(status.Peers), strings.Join(voters, ", "))
	var singletons []string
	for name, s := range v.Services {
		if !s.Spec.Every && s.Spec.ReplicaCount() == 1 {
			singletons = append(singletons, name)
		}
	}
	if len(singletons) > 0 {
		slices.Sort(singletons)
		fmt.Fprintln(out, "singletons:", strings.Join(singletons, ", "))
	}
	unsafe := 0
	for _, names := range scenarios {
		if reportLoss(out, &v, voters, len(status.Peers), names) {
			unsafe++
		}
	}
	if *quorum {
		for _, names := range scenarios {
			left := len(voters)
			for _, name := range names {
				if slices.Contains(voters, name) {
					left--
				}
			}
			if left <= len(status.Peers)/2 {
				return fmt.Errorf("losing %s would leave no ready majority", strings.Join(names, ","))
			}
		}
	}
	if *fail && unsafe != 0 {
		return fmt.Errorf("resilience preflight failed in %d of %d scenarios", unsafe, len(scenarios))
	}
	return nil
}

func resilienceList[S, T any](ctx context.Context, c *api.Client, kind string) (map[string]*spec.Typed[S, T], error) {
	var list []*spec.Typed[S, T]
	if _, err := c.Get(ctx, "/v1/objects/"+kind, &list); err != nil {
		return nil, err
	}
	byName := make(map[string]*spec.Typed[S, T], len(list))
	for _, obj := range list {
		if obj == nil || obj.Kind != kind || obj.Name == "" || byName[obj.Name] != nil {
			return nil, fmt.Errorf("invalid %s list", kind)
		}
		byName[obj.Name] = obj
	}
	return byName, nil
}

// reportLoss returns whether this scenario should fail preflight.
func reportLoss(out io.Writer, v *ctrl.View, voters []string, total int, lost []string) bool {
	up, quorum := 0, total/2+1
	for _, name := range voters {
		if !slices.Contains(lost, name) {
			up++
		}
	}
	unsafe := up < quorum
	fmt.Fprintf(out, "lose %s: voters=%d/%d quorum=%d", strings.Join(lost, ","), up, total, quorum)
	if unsafe {
		fmt.Fprint(out, " lost (placements require quorum)")
	} else {
		fmt.Fprint(out, " ok")
	}
	fmt.Fprintln(out)
	for _, name := range lost {
		if volumes := v.Nodes[name].Status.Volumes; len(volumes) > 0 {
			fmt.Fprintf(out, "  lost local volumes on %s: %s\n", name, strings.Join(slices.Sorted(maps.Keys(volumes)), ", "))
		}
	}
	v.Now = time.Now()
	for _, l := range ctrl.SimulateLoss(v, lost) {
		fmt.Fprintf(out, "  Service/%s lost=%d ready=%d", l.Name, l.Lost, l.Ready)
		if v.Services[l.Name].Spec.Every {
			fmt.Fprint(out, " every")
		}
		if len(l.Volumes) > 0 {
			fmt.Fprint(out, " volumes=", strings.Join(l.Volumes, ","))
		}
		if len(l.Placed) > 0 {
			fmt.Fprint(out, " fits=", strings.Join(l.Placed, ","))
		}
		if l.Unplaced > 0 {
			fmt.Fprintf(out, " unplaced=%d: %s", l.Unplaced, l.Reason)
		}
		fmt.Fprintln(out)
		if l.Ready < max(1, v.Services[l.Name].Spec.MinAvailable) || l.Unplaced > 0 || len(l.Volumes) > 0 {
			unsafe = true
		}
	}
	return unsafe
}
