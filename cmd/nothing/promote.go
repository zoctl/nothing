package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func promote(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("promote", flag.ExitOnError)
	version := fs.Uint64("version", 0, "Route version shown by get routes")
	weight := fs.Int("weight", 0, "target canary percentage awaiting approval")
	rest := parse(fs, args)
	if len(rest) != 1 || spec.ValidName(rest[0], 253) != nil || *version == 0 || *weight < 1 || *weight > 100 {
		return errors.New("usage: nothing promote ROUTE -version V -weight W")
	}
	path := fmt.Sprintf("/v1/routes/%s/promote/%d/%d", rest[0], *version, *weight)
	if err := c.Do(ctx, "POST", path, nil, nil); err != nil {
		return err
	}
	fmt.Fprintf(out, "Route/%s promoted to %d%%\n", rest[0], *weight)
	return nil
}
