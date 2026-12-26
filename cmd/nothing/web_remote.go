package main

import (
	"context"
	"errors"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

type webRemote interface {
	snapshot(context.Context) (string, func(), error)
	confirm(context.Context, string, string) bool
}

// gitDrift holds the comparison lock until the live reads finish. Leave
// part of its 15-second request budget for those reads.
func readWebRemote(ctx context.Context, remote webRemote, dir string) (string, []*spec.Object, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	repo, cleanup, err := remote.snapshot(ctx)
	if err != nil {
		return "", nil, err
	}
	defer cleanup()
	commit, objs, err := gitManifests(ctx, repo, dir)
	if err != nil {
		return "", nil, err
	}
	if !remote.confirm(ctx, repo, commit) || ctx.Err() != nil {
		return "", nil, errors.New("cannot confirm remote Git branch")
	}
	return commit, objs, nil
}
