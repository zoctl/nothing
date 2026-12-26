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
	if strings.HasPrefix(c.Token, server.PromoterPrefix) {
		if _, err := httpsRequests(ctx, c, "POST", path); err != nil {
			return err
		}
	}
	if err := c.Do(ctx, "POST", path, nil, nil); err != nil {
		return err
	}
	fmt.Fprintf(out, "Route/%s promoted to %d%%\n", rest[0], *weight)
	return nil
}

func mintPromoter(ctx context.Context, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("promoter mint", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	scope := fs.String("rollback", "", "service or route: kind/name/uid/version/generation")
	route := fs.String("route", "", "Route name")
	version := fs.Uint64("version", 0, "Route version")
	weight := fs.Int("weight", 0, "awaiting weight")
	ttl := fs.Duration("ttl", 5*time.Minute, "credential lifetime")
	if len(args) == 0 || args[0] != "mint" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 {
		return errors.New("usage: nothing promoter mint (-route ROUTE -version V -weight W | -rollback KIND/NAME/UID/VERSION/GEN) [-ttl 5m] NAME")
	}
	var restore, promote bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "rollback":
			restore = true
		case "route", "version", "weight":
			promote = true
		}
	})
	if restore && promote {
		return errors.New("cannot combine promotion and rollback scopes")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c, err := bearerClient("promoter mint")
	if err != nil {
		return err
	}
	var credential string
	if restore {
		credential, err = server.RollbackToken(c.Token, fs.Arg(0), *scope, *ttl)
	} else {
		credential, err = server.PromoterToken(c.Token, fs.Arg(0), *route, *version, *weight, *ttl)
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, credential)
	return err
}
