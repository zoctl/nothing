package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func guardRollout(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("guard", flag.ContinueOnError)
	gen := fs.Uint64("generation", 0, "generation to guard")
	timeout := fs.Duration("timeout", 5*time.Minute, "rollout deadline")
	observe := fs.Duration("observe", 30*time.Second, "continuous readiness required")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 || *gen < 2 || *observe < 0 || *timeout <= *observe {
		return errors.New("usage: nothing guard -generation GEN [-timeout 5m] [-observe 30s] SERVICE (GEN >= 2, timeout > observe)")
	}
	path := "/v1/objects/Service/" + url.PathEscape(fs.Arg(0))
	var uid uint64
	var since time.Time
	deadline := time.Now().Add(*timeout)
	for {
		var s spec.Service
		if _, err := c.Get(ctx, path, &s); err != nil {
			return err
		}
		if s.Kind != spec.KindService || s.Name != fs.Arg(0) || s.Generation != *gen || s.UID == 0 || (uid != 0 && s.UID != uid) || s.Spec.Every || s.Spec.ReplicaCount() < 1 {
			return errors.New("guard needs the specified generation of a fixed, nonempty Service")
		}
		uid = s.UID
		now := time.Now()
		if spec.RolloutReady(&s) {
			if since.IsZero() {
				since = now
			}
			if now.Sub(since) >= *observe {
				fmt.Fprintf(out, "%s generation %d ready\n", s.Ref(), *gen)
				return nil
			}
		} else {
			since = time.Time{}
		}
		if !now.Before(deadline) {
			if s.Status.Generation != *gen || !since.IsZero() {
				return errors.New("observation incomplete at deadline, no rollback")
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			// The leader rechecks identity, generation and health in the write.
			if err := c.Do(ctx, http.MethodPost, fmt.Sprintf("%s/rollback/%d/%d", path, uid, *gen), nil, nil); err != nil {
				return err
			}
			return fmt.Errorf("%s generation %d timed out, submitted rollback to %d", s.Ref(), *gen, *gen-1)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(2*time.Second, time.Until(deadline))):
		}
	}
}
