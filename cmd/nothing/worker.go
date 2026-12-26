package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/zoctl/nothing/internal/server"
)

func workerCredential(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker credential", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dir := fs.String("dir", "", "")
	var pin string
	fs.Func("run", "workspace Run name/UID", func(value string) error {
		if value == "" || pin != "" {
			return errors.New("need one workspace Run name/UID")
		}
		pin = value
		return nil
	})
	ttl := fs.Duration("ttl", 24*time.Hour, "")
	if len(args) == 0 || args[0] != "credential" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 || *dir == "" || filepath.Clean(*dir) != *dir {
		return errors.New("usage: nothing worker credential -dir NEW [-ttl 24h] [-run NAME/UID] NAME")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	token, record, err := server.WorkerCredential(fs.Arg(0), *ttl, pin)
	if err != nil {
		return err
	}
	if err := os.Mkdir(*dir, 0700); err != nil {
		return err
	}
	if err := publishSnapshot(ctx, filepath.Join(*dir, "token"), []byte(token)); err != nil {
		return err
	}
	return publishSnapshot(ctx, filepath.Join(*dir, "worker.key"), []byte(record))
}
