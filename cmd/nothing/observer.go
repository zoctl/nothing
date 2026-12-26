package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func observer(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("observer mint", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	ttl := fs.Duration("ttl", 15*time.Minute, "credential lifetime")
	var reads []string
	fs.Func("allow", "comma-separated reads: status,metrics,targets,events,upgrade/status and one of canary/NAME/UID/GENERATION or rotation/NAME/VERSION", func(s string) error {
		if reads != nil || s == "" {
			return errors.New("need one nonempty list of reads")
		}
		reads = strings.Split(s, ",")
		return nil
	})
	if len(args) == 0 || args[0] != "mint" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 {
		return errors.New("usage: nothing observer mint [-ttl 15m] [-allow READ,...] NAME")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	credential, err := server.ObserverToken(c.Token, fs.Arg(0), *ttl, reads...)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, credential)
	return err
}
