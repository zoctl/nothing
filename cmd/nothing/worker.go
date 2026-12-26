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
	if len(args) > 0 && args[0] == "retire" {
		return workerRetire(ctx, args[1:])
	}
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
	mint := server.WorkerCredential
	if len(args) > 0 && args[0] == "enroll" {
		mint = server.EnrollmentCredential
	} else if len(args) == 0 || args[0] != "credential" {
		return errors.New("expected worker credential, worker enroll, worker provision or worker retire")
	}
	if fs.Parse(args[1:]) != nil || fs.NArg() != 1 || *dir == "" || filepath.Clean(*dir) != *dir {
		return errors.New("usage: nothing worker credential|enroll -dir NEW [-ttl 24h] [-run NAME/UID] NAME|IP")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	token, record, err := mint(fs.Arg(0), *ttl, pin)
	if err != nil {
		return err
	}
	return writeWorkerCredential(ctx, *dir, token, record)
}

func writeWorkerCredential(ctx context.Context, dir, token, record string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	if err := publishSnapshot(ctx, filepath.Join(dir, "worker.key"), []byte(record)); err != nil {
		return err
	}
	if err := publishSnapshot(ctx, filepath.Join(dir, "token"), []byte(token)); err != nil {
		// Linking the file can succeed before the directory sync fails.
		return errors.Join(err, removeWorkerToken(dir))
	}
	return nil
}

func removeWorkerToken(dir string) error {
	if err := os.Remove(filepath.Join(dir, "token")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return errors.New("could not remove local worker token")
	}
	return nil
}

func workerRetire(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker retire", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	usage := errors.New("usage: nothing worker retire -key worker.key -keys worker.keys -out NEW")
	paths := map[string]string{}
	for _, name := range []string{"key", "keys", "out"} {
		fs.Func(name, "", func(path string) error {
			if path == "" || filepath.Clean(path) != path || paths[name] != "" {
				return usage
			}
			paths[name] = path
			return nil
		})
	}
	if fs.Parse(args) != nil || fs.NArg() != 0 || len(paths) != 3 {
		return usage
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	policy, err := server.RetireWorkerKey(paths["key"], paths["keys"])
	if err != nil {
		return err
	}
	return publishSnapshot(ctx, paths["out"], policy)
}
