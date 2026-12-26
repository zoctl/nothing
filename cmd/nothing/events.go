package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"net/url"
	"strconv"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/store"
)

func events(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("events", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	since := fs.String("since", "", "after this index, or since an RFC3339 time or duration ago")
	object := fs.String("object", "", "only this Kind/name")
	format := fs.String("o", "", "json for machine-readable output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || (*format != "" && *format != "json") {
		return errors.New("usage: nothing events [--since INDEX|TIME|DURATION] [--object KIND/NAME] [-o json]")
	}
	q := url.Values{}
	if *since != "" {
		q.Set("since", *since)
	}
	if *object != "" {
		q.Set("object", *object)
	}
	u := url.URL{Path: "/v1/events", RawQuery: q.Encode()}
	var list []store.ClusterEvent
	if _, err := c.Get(ctx, u.RequestURI(), &list); err != nil {
		return err
	}
	if *format == "json" {
		return printJSON(out, list)
	}
	rows := [][]string{{"INDEX", "TIME", "OBJECT", "GENERATION", "EVENT"}}
	for _, e := range list {
		generation := strconv.FormatUint(e.Generation, 10)
		event := e.Type
		if e.Object == store.RaftObject {
			generation = "-"
			event += " term=" + strconv.FormatUint(e.Term, 10) + " memberID=" + strconv.FormatInt(e.MemberID, 10)
		}
		if e.Approver != "" {
			event += " by " + e.Approver
		}
		if e.Decision != "" {
			event += " decision=" + e.Decision
			if e.Node != "" {
				event += " node=" + e.Node
			}
		}
		rows = append(rows, []string{strconv.FormatUint(e.Index, 10), e.Time.UTC().Format(time.RFC3339), e.Object, generation, event})
	}
	return writeRows(out, rows)
}
