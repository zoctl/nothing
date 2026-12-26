package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

type upgradeRow struct {
	Node        string            `json:"node"`
	Control     string            `json:"control"`
	Supervisor  string            `json:"supervisor"`
	Installed   string            `json:"installed"`
	IdleUpgrade spec.IdleUpgrade  `json:"idleUpgrade"`
	Rescue      spec.RescueStatus `json:"rescue,omitempty"`
	Status      string            `json:"status"`
	Target      string            `json:"target,omitempty"`
	AtTarget    *bool             `json:"atTarget,omitempty"`
}

const fleetUsage = "nothing upgrade -version VERSION -job NAME -voters N -node CANARY [-node NAME ...] [-window 2h] [-apply]"

func fleetUpgrade(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("upgrade", flag.ContinueOnError)
	var nodes, versions, names files
	fs.Var(&nodes, "node", "node to upgrade, first is the canary")
	fs.Var(&versions, "version", "already installed target")
	fs.Var(&names, "job", "new maintenance Job name")
	voters := fs.Int("voters", 0, "expected voter count")
	window := fs.Duration("window", 2*time.Hour, "maintenance window")
	apply := fs.Bool("apply", false, "start the reviewed upgrade")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || len(names) != 1 || len(versions) != 1 || !spec.ValidVersionLabel(versions[0]) || len(nodes) == 0 {
		return errors.New("usage: " + fleetUsage)
	}
	zero := 0
	j := spec.Job{Meta: spec.Meta{Kind: spec.KindJob, Name: names[0]}, Spec: spec.JobSpec{
		Every: true, Parallel: 1, Retries: &zero, Deadline: spec.Duration(time.Minute),
		Maintenance: &spec.Maintenance{
			Nodes: nodes, Voters: *voters, Window: spec.Duration(*window),
			Recovery: spec.Duration(time.Minute), SupervisorVersion: versions[0],
		},
	}}
	obj := j.Object()
	if err := spec.Check(obj); err != nil {
		return err
	}
	if _, err := httpsRequests(ctx, c, http.MethodPost, "/v1/apply-checked"); err != nil {
		return err
	}
	rs, err := newCheckedApply([]*spec.Object{obj}).send(ctx, c, !*apply)
	if err != nil {
		return err
	}
	if rs[0].Action != "created" {
		return errors.New("expected a new upgrade Job")
	}
	if !*apply {
		return printJSON(out, obj)
	}
	return printApply(out, rs, false)
}

func upgradeStatus(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	usage := errors.New("usage: nothing upgrade status [-target VERSION [-node NAME ...]] [-o json]")
	if len(args) == 0 || args[0] != "status" {
		return usage
	}
	fs := flag.NewFlagSet("upgrade status", flag.ContinueOnError)
	format := fs.String("o", "", "output format: json (default: text)")
	var targets, selected files
	fs.Var(&targets, "target", "require this exact version")
	fs.Var(&selected, "node", "check this node (repeatable)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || (*format != "" && *format != "json") {
		return usage
	}
	if len(targets) > 1 || len(targets) == 0 && len(selected) != 0 {
		return usage
	}
	if len(targets) == 1 || c.IsObserver() {
		target := ""
		if len(targets) == 1 {
			target = targets[0]
			if !spec.ValidVersionLabel(target) {
				return usage
			}
		}
		slices.Sort(selected)
		for i, name := range selected {
			if spec.ValidName(name, 63) != nil || i > 0 && name == selected[i-1] {
				return usage
			}
		}
		return checkUpgrade(ctx, out, c, *format, target, selected)
	}
	nodes, err := diagnostic.List[spec.NodeSpec, spec.NodeStatus](ctx, c, spec.KindNode)
	if err != nil {
		return err
	}
	report := make([]upgradeRow, 0, len(nodes))
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		report = append(report, upgradeSummary(nodes[name]))
	}
	return showUpgrades(out, *format, report)
}

func upgradeSummary(n *spec.Node) upgradeRow {
	s := n.Status
	return upgradeRow{Node: n.Name, Control: s.Version, Supervisor: s.SupervisorVersion, Installed: s.InstalledVersion, IdleUpgrade: s.IdleUpgrade, Rescue: s.Rescue, Status: spec.UpgradeStatus(n)}
}

func checkUpgrade(ctx context.Context, out io.Writer, c *api.Client, format, target string, selected []string) error {
	const path = "/v1/upgrade/status"
	if c.IsObserver() {
		if _, err := httpsRequests(ctx, c, "GET", path); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var rows []api.UpgradeNode
	if _, err := c.Get(ctx, path, &rows); err != nil {
		return diagnostic.ReadError("upgrade", "leader upgrade status", err)
	}
	byName := make(map[string]api.UpgradeNode, len(rows))
	for _, row := range rows {
		n := row.Node
		if n == nil || n.Kind != spec.KindNode || spec.ValidName(n.Name, 63) != nil || n.Version == 0 || byName[n.Name].Node != nil {
			return errors.New("invalid leader upgrade report")
		}
		byName[n.Name] = row
	}
	if len(selected) == 0 {
		selected = slices.Sorted(maps.Keys(byName))
	}
	report := make([]upgradeRow, 0, len(selected))
	complete := len(selected) != 0
	for _, name := range selected {
		row := byName[name]
		r := upgradeRow{Node: name, Status: "missing node"}
		atTarget := false
		if n := row.Node; n != nil {
			r = upgradeSummary(n)
			switch {
			case !n.Status.Ready:
				r.Status = "offline"
			case !row.Fresh:
				r.Status = "waiting: fresh heartbeat"
			case target == "":
				// Observer inventory only; preserve the ordinary version summary.
			case r.Control == target && r.Supervisor == target && r.Installed == target:
				r.Status, atTarget = "at target", true
			case r.Control == r.Supervisor && r.Control == r.Installed && r.Control != "" && r.Control != "supervisor-only":
				r.Status = "waiting: different version"
			}
		}
		if target != "" {
			r.Target, r.AtTarget = target, &atTarget
			complete = complete && atTarget
		}
		report = append(report, r)
	}
	if err := showUpgrades(out, format, report); err != nil {
		return err
	}
	if target != "" && !complete {
		return errors.New("upgrade target not confirmed: " + target)
	}
	return nil
}

func showUpgrades(out io.Writer, format string, report []upgradeRow) error {
	if format == "json" {
		return printJSON(out, report)
	}
	rows := [][]string{{"NODE", "CONTROL", "SUPERVISOR", "INSTALLED", "IDLE UPGRADE", "STATUS"}}
	if len(report) > 0 && report[0].Target != "" {
		rows[0] = append(rows[0], "TARGET")
	}
	showRescue := slices.ContainsFunc(report, func(r upgradeRow) bool { return r.Rescue != "" })
	if showRescue {
		rows[0] = append(rows[0], "RESCUE")
	}
	for _, r := range report {
		row := []string{r.Node, r.Control, r.Supervisor, r.Installed, string(r.IdleUpgrade), r.Status}
		if r.Target != "" {
			row = append(row, r.Target)
		}
		if showRescue {
			row = append(row, string(r.Rescue))
		}
		for i, v := range row {
			row[i] = dash(cleanLine(v))
		}
		rows = append(rows, row)
	}
	return writeRows(out, rows)
}
