package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"strconv"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/store"
)

func audit(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("audit", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	path := "/v1/audit"
	var since uint64
	fs.Func("since", "after this audit index", func(value string) error {
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil || path != "/v1/audit" {
			return errors.New("expected a single decimal index")
		}
		since = n
		path += "?since=" + value
		return nil
	})
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		return errors.New("usage: nothing audit [--since INDEX]")
	}
	var page store.AuditPage
	index, err := c.Get(ctx, path, &page)
	if err != nil {
		return err
	}
	if index == 0 || index != page.Index || page.Records == nil || index < since || page.UnavailableThrough > index || fs.NFlag() != 0 && since < page.UnavailableThrough {
		return errors.New("invalid or incomplete audit page")
	}
	last := since
	for _, record := range page.Records {
		if record.Index <= since || record.Index < last || record.Index > index {
			return errors.New("inconsistent audit record index")
		}
		last = record.Index
	}
	return printJSON(out, page)
}
