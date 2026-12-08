package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
)

// nodeGC is nothing node gc: one pass of the node's gc, now.
func nodeGC(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("node gc", flag.ExitOnError)
	dry := fs.Bool("dry", false, "only say what would go")
	older := fs.Duration("older", -1, "the age for images and files both, in place of the agent's")
	rest := parse(fs, args)
	if len(rest) != 1 {
		return errors.New("usage: nothing node gc [-dry] [-older 24h] NODE")
	}
	q := url.Values{}
	if *dry {
		q.Set("dry", "1")
	}
	if *older >= 0 {
		q.Set("older", older.String())
	}
	var rep node.GCReport
	if err := c.DoWithin(ctx, 10*time.Minute, http.MethodPost, "/v1/nodes/"+url.PathEscape(rest[0])+"/gc?"+q.Encode(), nil, &rep); err != nil {
		return err
	}
	printGC(out, rep)
	if len(rep.Errors) > 0 {
		return fmt.Errorf("%s left", plural(len(rep.Errors), "error"))
	}
	return nil
}

func printGC(out io.Writer, rep node.GCReport) {
	for _, im := range rep.Images {
		fmt.Fprintln(out, "image", im)
	}
	for _, in := range rep.Instances {
		fmt.Fprintln(out, "files Instance/"+in)
	}
	for _, ws := range rep.Workspaces {
		fmt.Fprintln(out, "workspace", ws)
	}
	for _, e := range rep.Errors {
		fmt.Fprintln(out, "error", e)
	}
	verb := "removed"
	if rep.Dry {
		verb = "would remove"
	}
	if len(rep.Images)+len(rep.Instances)+len(rep.Workspaces) == 0 {
		fmt.Fprintln(out, "nothing to remove")
		return
	}
	var what []string
	if n := len(rep.Images); n > 0 {
		what = append(what, plural(n, "image"))
	}
	if n := len(rep.Instances); n > 0 {
		what = append(what, "the files of "+plural(n, "instance"))
	}
	if n := len(rep.Workspaces); n > 0 {
		what = append(what, plural(n, "workspace"))
	}
	fmt.Fprintf(out, "%s %s (%s of files)\n", verb, strings.Join(what, ", "), human(uint64(rep.Bytes)))
}
