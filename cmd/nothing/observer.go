package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func observer(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("observer mint", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	ttl := fs.Duration("ttl", 15*time.Minute, "credential lifetime")
	if len(args) == 0 || args[0] != "mint" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 {
		return errors.New("usage: nothing observer mint [-ttl 15m] NAME")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	credential, err := server.ObserverToken(c.Token, fs.Arg(0), *ttl)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, credential)
	return err
}
