package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// A generation alone doesn't cover relabels or delete/recreate.
type checkedApply struct {
	Objects    []*spec.Object          `json:"objects"`
	Expect     map[string]server.Match `json:"expect"`
	GitSet     string                  `json:"gitset,omitempty"`
	GitCommit  string                  `json:"gitCommit,omitempty"`
	GitResume  bool                    `json:"gitResume,omitempty"`
	Members    map[string]server.Match `json:"members,omitempty"`
	Repository *server.Match           `json:"repository,omitempty"`
}

func newCheckedApply(objs []*spec.Object) checkedApply {
	r := checkedApply{Objects: objs, Expect: make(map[string]server.Match)}
	for _, o := range objs {
		r.Expect[o.Ref()] = server.Match{}
	}
	return r
}

func (r checkedApply) match(m spec.Meta) {
	r.Expect[m.Ref()] = server.Match{UID: m.UID, Version: m.Version}
}

func (r checkedApply) send(ctx context.Context, c *api.Client, dry bool) ([]server.ApplyResult, error) {
	path := "/v1/apply-checked"
	if dry {
		path += "?dry=1"
	}
	var rs []server.ApplyResult
	if err := c.Do(ctx, http.MethodPost, path, r, &rs); err != nil {
		return nil, err
	}
	invalid := errors.New("invalid checked apply result")
	if len(rs) != len(r.Objects) {
		return nil, invalid
	}
	for i, v := range rs {
		if v.Ref != r.Objects[i].Ref() || (v.Action != "changed" && v.Action != "created" && v.Action != "unchanged") {
			return nil, invalid
		}
	}
	return rs, nil
}

type gitSource struct {
	repo, dir, set, approve string
}

func (s *gitSource) flags(fs *flag.FlagSet) {
	fs.StringVar(&s.repo, "repo", ".", "local checkout")
	fs.StringVar(&s.dir, "dir", "", "manifest directory at HEAD")
	fs.StringVar(&s.set, "set", "", "value of the gitset label")
	seen := false
	fs.Func("approve", "apply this full commit ID", func(id string) error {
		if seen {
			return errors.New("provide only one approval")
		}
		s.approve, seen = id, true
		return nil
	})
}

func drift(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("drift", flag.ContinueOnError)
	var src gitSource
	src.flags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || src.dir == "" || spec.ValidName(src.set, 50) != nil {
		return errors.New("usage: nothing drift -dir DIR -set NAME [-repo PATH] [-approve COMMIT]")
	}
	return src.run(ctx, out, c, gitMode{})
}

// A dry comparison and its write share the same manifests and read set.
func (s gitSource) run(ctx context.Context, out io.Writer, c *api.Client, mode gitMode) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if mode.remote != nil {
		dir, cleanup, err := mode.remote.snapshot(ctx)
		if err != nil {
			return err
		}
		defer cleanup()
		s.repo = dir
	}
	commit, objs, err := gitManifests(ctx, s.repo, s.dir)
	if err != nil {
		return err
	}
	if s.approve != "" && s.approve != commit {
		return errors.New("approval does not match HEAD")
	}
	for _, o := range objs {
		if o.Labels["gitset"] != s.set {
			return errors.New("every manifest must have the requested gitset label")
		}
	}
	req := newCheckedApply(objs)
	req.GitSet = s.set
	if mode.sync {
		req.GitCommit = commit
		if mode.repository != nil {
			req.Repository = &mode.repository.match
		}
	}
	report := gitReport{Commit: commit, Set: s.set, Time: time.Now().UTC()}
	// List just our inventory. If a name is in use outside the set, even
	// a stale list can't grant ownership: the write requires absence.
	for _, k := range spec.GitKinds {
		var inventory []spec.Meta
		if _, err := c.Get(ctx, "/v1/objects/"+k+"?selector=gitset%3D"+s.set, &inventory); err != nil {
			return errors.New("cannot read Git inventory")
		}
		for _, m := range inventory {
			if m.Kind != k || m.Labels["gitset"] != s.set || m.UID == 0 || m.Version < m.UID || m.Owner != "" || spec.ValidName(m.Name, 255) != nil {
				return errors.New("invalid Git inventory")
			}
			// A restarted timer must not downgrade a newer deployment. The
			// version match protects this decision through the checked write.
			if mode.interval > 0 && s.approve != "" && m.GitCommit != "" && m.GitCommit != commit {
				return errors.New("another commit is recorded; review and sync once before starting a timer")
			}
			if _, ok := req.Expect[m.Ref()]; ok {
				req.match(m)
			} else {
				report.Orphans = append(report.Orphans, m.Ref())
			}
		}
	}
	if len(report.Orphans) > 0 {
		slices.Sort(report.Orphans)
		return report.finish(out, mode, "blocked", errors.New("managed objects missing from Git; refusing to prune or apply"))
	}
	rs, err := req.send(ctx, c, true)
	if err != nil {
		return errors.New("Git comparison failed; check ownership, concurrent changes and server version")
	}
	for _, r := range rs {
		if r.GitHold {
			report.Held = append(report.Held, r.Ref)
		}
		switch r.Action {
		case "created":
			report.Missing = append(report.Missing, r.Ref)
		case "changed":
			if r.SourceOnly {
				report.Source = append(report.Source, r.Ref)
			} else {
				report.Changed = append(report.Changed, r.Ref)
			}
		}
	}
	if len(report.Held) > 0 && !mode.resume {
		return report.finish(out, mode, "blocked", errors.New("Git sync paused by rollback; review before a one-shot sync with -resume"))
	}
	if mode.resume && len(report.Held) == 0 {
		return errors.New("no rollback to resume")
	}
	if report.count() == 0 {
		return report.finish(out, mode, "inSync", nil)
	}
	if s.approve == "" {
		if !mode.sync {
			err = errors.New("Git drift detected")
		}
		return report.finish(out, mode, "preview", err)
	}
	// A checkout may have moved during the comparison. Never substitute
	// new manifests or reuse this approval on a different HEAD.
	if head, err := manifestHead(ctx, s.repo); err != nil || head != commit {
		return errors.New("cannot confirm approved HEAD after comparison")
	}
	if mode.remote != nil && !mode.remote.confirm(ctx, s.repo, commit) {
		return errors.New("cannot confirm approved remote branch after comparison")
	}
	req.GitResume = mode.resume
	if _, err := req.send(ctx, c, false); err != nil {
		return report.finish(out, mode, "unconfirmed", errors.New("checked apply failed; recheck drift before retrying"))
	}
	return report.finish(out, mode, "applied", nil)
}
