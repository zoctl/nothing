package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const workerProvisionUsage = "nothing worker provision -run NAME/UID -dir NEW -hook PATH [-ttl 1h] IP"

func workerProvision(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker provision", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var dir, hook, pin stringFlags
	fs.Var(&dir, "dir", "")
	fs.Var(&hook, "hook", "")
	fs.Var(&pin, "run", "")
	ttl := fs.Duration("ttl", time.Hour, "")
	if fs.Parse(args) != nil || fs.NArg() != 1 || len(dir) != 1 || len(hook) != 1 || len(pin) != 1 || pin[0] == "" {
		return errors.New("usage: " + workerProvisionUsage)
	}
	c, err := bearerClient("worker provision")
	if err != nil {
		return err
	}
	return provisionWorker(ctx, c, dir[0], hook[0], pin[0], fs.Arg(0), *ttl, 5*time.Second)
}

func provisionWorker(ctx context.Context, c *api.Client, dir, hook, pin, ip string, ttl, interval time.Duration) (err error) {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || pin == "" || !server.CanMint(c.Token) {
		return errors.New("worker provision requires an absolute new directory, a Run pin and the cluster token")
	}
	if err := checkWorkerHook(hook); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, ttl)
	defer cancel()
	token, record, err := server.EnrollmentCredential(ip, ttl, pin)
	if err != nil {
		return err
	}
	name := strings.Fields(record)[0]
	path := "/v1/runs/" + pin + "/worker/" + name
	if _, err := httpsRequests(ctx, c, http.MethodPost, path); err != nil {
		return err
	}
	if err := writeWorkerCredential(ctx, dir, token, record); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, removeWorkerToken(dir)) }()
	if err := publishSnapshot(ctx, filepath.Join(dir, "ip"), []byte(ip+"\n")); err != nil {
		return err
	}
	check := func(ctx context.Context, method, suffix string) (string, error) {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		var out server.RunWorker
		if err := c.DoWithin(ctx, 10*time.Second, method, path+suffix, nil, &out); err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			// A proxy error can echo the Authorization header.
			var ae *api.Error
			if errors.As(err, &ae) {
				return "", fmt.Errorf("server returned HTTP %d", ae.Status)
			}
			return "", errors.New("worker claim unavailable")
		}
		if out.Run != pin || out.Worker != name {
			return "", errors.New("unexpected worker claim")
		}
		return out.Phase, nil
	}
	// A lost POST response can hide a committed claim. Abort only our
	// exact identity, never the winning provisioner or a reused Run name.
	started, ended := false, false
	defer func() {
		cleanup := context.WithoutCancel(ctx)
		if !ended {
			phase, e := check(cleanup, http.MethodPost, "/abort")
			if e != nil || !workerRunEnded(phase) {
				err = errors.Join(err, errors.New("could not confirm cancellation; check this Run's UID and worker before cancelling manually"))
			}
		}
		if started {
			// Even a partial setup may have installed keys on some servers.
			down, stop := context.WithTimeout(cleanup, 5*time.Minute)
			defer stop()
			if e := runWorkerHook(down, hook, "down", dir); e != nil {
				err = errors.Join(err, fmt.Errorf("worker cleanup failed, verify revocation and teardown: %w", e))
			}
		}
	}()
	phase, err := check(ctx, http.MethodPost, "")
	if err != nil {
		return fmt.Errorf("claim worker: %w", err)
	}
	if phase != spec.RunRunning {
		return errors.New("Run is not running")
	}
	started = true
	up, stop := context.WithTimeout(ctx, 5*time.Minute)
	ready := make(chan error, 1)
	go func() { ready <- runWorkerHook(up, hook, "up", dir) }()
	defer func() {
		stop()
		// Never overlap setup and teardown.
		if ready != nil {
			<-ready
		}
	}()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e := <-ready:
			ready = nil
			if e != nil {
				return fmt.Errorf("worker setup: %w", e)
			}
		case <-tick.C:
		}
		phase, err = check(ctx, http.MethodGet, "")
		if err != nil {
			return fmt.Errorf("check worker claim: %w", err)
		}
		if phase == spec.RunRunning {
			continue
		}
		ended = workerRunEnded(phase)
		if !ended {
			return errors.New("unexpected Run phase")
		}
		if phase != spec.RunSucceeded {
			return fmt.Errorf("Run %s", phase)
		}
		return nil
	}
}

func workerRunEnded(phase string) bool {
	return (&spec.WorkflowRunStatus{Phase: phase}).Done()
}
