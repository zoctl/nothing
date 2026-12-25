package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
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
	Objects []*spec.Object          `json:"objects"`
	Expect  map[string]server.Match `json:"expect"`
	GitSet  string                  `json:"gitset,omitempty"`
	Members map[string]server.Match `json:"members,omitempty"`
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

func drift(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("drift", flag.ContinueOnError)
	repo := fs.String("repo", ".", "local checkout")
	dir := fs.String("dir", "", "manifest directory at HEAD")
	set := fs.String("set", "", "value of the gitset label")
	approve := fs.String("approve", "", "apply this full commit ID")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *dir == "" || spec.ValidName(*set, 50) != nil {
		return errors.New("usage: nothing drift -dir DIR -set NAME [-repo PATH] [-approve COMMIT]")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	commit, objs, err := gitManifests(ctx, *repo, *dir)
	if err != nil {
		return err
	}
	if *approve != "" && *approve != commit {
		return errors.New("approval does not match HEAD")
	}
	for _, o := range objs {
		if o.Labels["gitset"] != *set {
			return errors.New("every manifest must have the requested gitset label")
		}
	}
	req := newCheckedApply(objs)
	req.GitSet = *set
	// List just our inventory. If a name is in use outside the set, even
	// a stale list can't grant ownership: the write requires absence.
	var orphans []string
	for _, k := range spec.GitKinds {
		var inventory []spec.Meta
		if _, err := c.Get(ctx, "/v1/objects/"+k+"?selector=gitset%3D"+*set, &inventory); err != nil {
			return errors.New("cannot read Git inventory")
		}
		for _, m := range inventory {
			if m.Kind != k || m.Labels["gitset"] != *set || m.UID == 0 || m.Version < m.UID || m.Owner != "" || spec.ValidName(m.Name, 255) != nil {
				return errors.New("invalid Git inventory")
			}
			if _, ok := req.Expect[m.Ref()]; ok {
				req.match(m)
			} else {
				orphans = append(orphans, m.Ref())
			}
		}
	}
	slices.Sort(orphans)
	for _, ref := range orphans {
		fmt.Fprintln(out, "orphan", ref)
	}
	if len(orphans) > 0 {
		return errors.New("managed objects missing from Git; refusing to prune or apply")
	}
	rs, err := req.send(ctx, c, true)
	if err != nil {
		return errors.New("Git comparison failed; check ownership, concurrent changes and server version")
	}
	fmt.Fprintln(out, "commit", commit)
	changes := 0
	for _, r := range rs {
		if r.Action == "unchanged" {
			continue
		}
		action := "changed"
		if r.Action == "created" {
			action = "missing"
		}
		fmt.Fprintln(out, action, r.Ref)
		changes++
	}
	if changes == 0 {
		_, err = fmt.Fprintln(out, "in sync")
		return err
	}
	if *approve == "" {
		return errors.New("Git drift detected")
	}
	if _, err := req.send(ctx, c, false); err != nil {
		return errors.New("checked apply failed; recheck drift before retrying")
	}
	_, err = fmt.Fprintf(out, "applied %d changes\n", changes)
	return err
}
