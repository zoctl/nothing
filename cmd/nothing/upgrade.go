package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"maps"
	"slices"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

type upgradeRow struct {
	Node        string           `json:"node"`
	Control     string           `json:"control"`
	Supervisor  string           `json:"supervisor"`
	Installed   string           `json:"installed"`
	IdleUpgrade spec.IdleUpgrade `json:"idleUpgrade"`
	Status      string           `json:"status"`
}

func upgradeStatus(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	usage := errors.New("usage: nothing upgrade status [-o json]")
	if len(args) == 0 || args[0] != "status" {
		return usage
	}
	fs := flag.NewFlagSet("upgrade status", flag.ContinueOnError)
	format := fs.String("o", "", "output format: json (default: text)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || (*format != "" && *format != "json") {
		return usage
	}
	nodes, err := diagnostic.List[spec.NodeSpec, spec.NodeStatus](ctx, c, spec.KindNode)
	if err != nil {
		return err
	}
	report := make([]upgradeRow, 0, len(nodes))
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		n := nodes[name]
		s := n.Status
		report = append(report, upgradeRow{name, s.Version, s.SupervisorVersion, s.InstalledVersion, s.IdleUpgrade, spec.UpgradeStatus(n)})
	}
	if *format == "json" {
		return printJSON(out, report)
	}
	rows := [][]string{{"NODE", "CONTROL", "SUPERVISOR", "INSTALLED", "IDLE UPGRADE", "STATUS"}}
	for _, r := range report {
		row := []string{r.Node, r.Control, r.Supervisor, r.Installed, string(r.IdleUpgrade), r.Status}
		for i, v := range row {
			row[i] = dash(cleanLine(v))
		}
		rows = append(rows, row)
	}
	return writeRows(out, rows)
}
