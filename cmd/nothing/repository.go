package main

import (
	"context"
	"errors"
	"flag"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const repositoryUsage = "nothing sync -repository NAME/UID/VERSION (-preview [-watch] | -approve COMMIT [-resume] | -reconcile [-watch]) [-o json [-alerts]]"

// Never follow edits to a URL or approval with the operator's SSH keys.
type repositorySync struct {
	pin         string
	match       server.Match
	watch, auto bool
}

func (r *repositorySync) flags(fs *flag.FlagSet) {
	fs.Func("repository", "reviewed NAME/UID/VERSION", func(pin string) error {
		if pin == "" || r.pin != "" {
			return errors.New("provide one Repository pin")
		}
		r.pin = pin
		return nil
	})
	fs.BoolVar(&r.watch, "watch", false, "repeat at the Repository interval")
	fs.BoolVar(&r.auto, "reconcile", false, "apply the Repository's approved commit")
}

func (r *repositorySync) options(fs *flag.FlagSet, s *gitSource, preview, resume bool) bool {
	valid := true
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "repository", "preview", "approve", "resume", "alerts", "o", "watch", "reconcile":
		default:
			valid = false
		}
	})
	if s.approve != "" {
		valid = valid && !preview && !r.auto && !r.watch
	} else {
		valid = valid && preview != r.auto && !resume
	}
	if !valid {
		return false
	}
	parts := strings.Split(r.pin, "/")
	if len(parts) != 3 || spec.ValidName(parts[0], 50) != nil {
		return false
	}
	s.set = parts[0]
	for i, n := range []*uint64{&r.match.UID, &r.match.Version} {
		v, err := strconv.ParseUint(parts[i+1], 10, 64)
		if err != nil || v == 0 || strconv.FormatUint(v, 10) != parts[i+1] {
			return false
		}
		*n = v
	}
	return r.match.Version >= r.match.UID
}

func (r *repositorySync) load(ctx context.Context, c *api.Client, s *gitSource, m *gitMode) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var o spec.Object
	if _, err := c.Get(ctx, "/v1/objects/Repository/"+s.set, &o); err != nil {
		return errors.New("cannot read Repository")
	}
	if o.Kind != spec.KindRepository || o.Name != s.set || o.UID != r.match.UID || o.Version != r.match.Version || o.Owner != "" || spec.Check(&o) != nil {
		return errors.New("invalid or changed Repository; review its source and version again")
	}
	repo, err := spec.Decode[spec.RepositorySpec, struct{}](&o)
	if err != nil {
		return errors.New("invalid Repository")
	}
	p := repo.Spec
	if r.auto {
		if p.Mode != "sync" {
			return errors.New("-reconcile requires sync mode")
		}
		s.approve = p.ApprovedCommit
	} else if s.approve != "" && (p.Mode == "report" || p.Mode == "sync" && p.ApprovedCommit != s.approve) {
		return errors.New("Repository does not allow this approval")
	}
	s.dir = p.Path
	m.remote = parseGitRemote(p.URL, p.Branch)
	if m.remote == nil {
		return errors.New("invalid Repository remote")
	}
	if r.watch {
		m.interval = p.Interval.D()
	}
	return nil
}
