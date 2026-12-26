package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

func diagnose(ctx context.Context, out io.Writer, c *api.Client, cmd string, args []string) error {
	var kind, name string
	if cmd == "explain" || cmd == "dependencies" {
		if len(args) >= 2 {
			kind, _ = spec.KnownKind(args[0])
			name = args[1]
			args = args[2:]
		}
		if !diagnostic.Valid(cmd, kind, name) {
			if cmd == "dependencies" {
				return errors.New("usage: nothing dependencies service NAME [-o json]")
			}
			return errors.New("usage: nothing explain service|job|instance NAME [-o json]")
		}
	}
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	format := fs.String("o", "", "")
	if fs.Parse(args) != nil || fs.NArg() != 0 || (*format != "" && *format != "json") {
		return errors.New(cmd + ": expected only [-o json] after arguments")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	report, err := diagnostic.Read(ctx, c, cmd, kind, name)
	if err != nil {
		return err
	}
	if *format == "json" {
		return printJSON(out, report)
	}
	switch r := report.(type) {
	case []ctrl.NodeCapacity:
		return showCapacity(out, r)
	case []diagnostic.Wait:
		return showPending(out, r)
	case diagnostic.Placement:
		return showPlacement(out, r)
	case diagnostic.Dependencies:
		return showDependencies(out, r)
	default:
		return errors.New("unknown diagnostic report")
	}
}

func showCapacity(out io.Writer, rows []ctrl.NodeCapacity) error {
	total := func(n int) string {
		if n <= 0 {
			return "?"
		}
		return strconv.Itoa(n)
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NODE\tSTATE\tCPU(m) HELD/TOTAL\tMiB HELD/TOTAL\tDISK(MiB) HELD/TOTAL\tIOPS HELD/TOTAL\tFREE PORTS\tMAINTENANCE\tPRESSURE")
	for _, r := range rows {
		fmt.Fprintf(w, "%s\t%s\t%d/%s\t%d/%s\t%d/%d\t%d/%d\t%d\t%t\t%s\n",
			r.Node, r.State, r.ReservedCPU, total(r.CPU), r.ReservedMemory, total(r.Memory),
			r.ReservedDisk, r.Disk, r.ReservedIOPS, r.IOPS, r.FreePorts, r.Maintenance, dash(strings.Join(r.Pressure, ",")))
	}
	return w.Flush()
}

func showPending(out io.Writer, rows []diagnostic.Wait) error {
	if len(rows) == 0 {
		_, err := fmt.Fprintln(out, "no pending work reported")
		return err
	}
	for _, r := range rows {
		if _, err := fmt.Fprintf(out, "%s: %s\n", r.Object, r.Detail); err != nil {
			return err
		}
	}
	return nil
}

func showPlacement(out io.Writer, r diagnostic.Placement) error {
	var text strings.Builder
	fmt.Fprintf(&text, "%s: %s\n", r.Object, r.Detail)
	for _, c := range r.Roles {
		fmt.Fprintf(&text, "  role %s: %d ready, %d unconfirmed\n", c.Role, c.Ready, c.Unconfirmed)
	}
	for _, f := range r.Nodes {
		detail := "fits"
		switch {
		case f.Assigned:
			detail = "already assigned"
		case f.Rejected != "":
			detail = diagnosticText(f.Rejected)
		case f.Rank > 0:
			detail = fmt.Sprintf("fits, rank %d", f.Rank)
		}
		if f.Hint != "" {
			detail += "; " + diagnosticText(f.Hint)
		}
		fmt.Fprintf(&text, "  %s: %s\n", f.Node, detail)
	}
	_, err := io.WriteString(out, text.String())
	return err
}

func diagnosticText(s string) string {
	q := strconv.Quote(s)
	return q[1 : len(q)-1]
}

func showDependencies(out io.Writer, report diagnostic.Dependencies) error {
	list := func(refs []string) string {
		if len(refs) == 0 {
			return "-"
		}
		for i, ref := range refs {
			refs[i] = diagnosticText(ref)
		}
		return strings.Join(refs, ", ")
	}
	_, err := fmt.Fprintf(out, "%s\n  inputs: %s\n  primary for: %s\n  canary for: %s\n", report.Object, list(report.Inputs), list(report.Primary), list(report.Canary))
	return err
}
