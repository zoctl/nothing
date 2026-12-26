package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

type gitMode struct {
	sync, resume, json bool
	interval           time.Duration
}

func syncCmd(ctx context.Context, out io.Writer, args []string) error {
	src, mode, err := parseSync(args)
	if err != nil {
		return err
	}
	c, err := bearerClient("sync")
	if err != nil {
		return err
	}
	return src.reconcile(ctx, out, c, mode)
}

func parseSync(args []string) (gitSource, gitMode, error) {
	fs := flag.NewFlagSet("sync", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var src gitSource
	src.flags(fs)
	preview := fs.Bool("preview", false, "report without writing")
	resume := fs.Bool("resume", false, "clear rollback holds on this one approved sync")
	interval := fs.Duration("interval", 0, "wait between comparisons (10s to 24h)")
	format := fs.String("o", "text", "text or json")
	err := fs.Parse(args)
	// In particular, -preview=false must never turn a preview into a write.
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "preview" && !*preview || f.Name == "resume" && !*resume ||
			f.Name == "approve" && !spec.ValidGitID(src.approve) ||
			f.Name == "interval" && (*interval < 10*time.Second || *interval > 24*time.Hour) {
			err = errors.New("invalid option")
		}
	})
	if err != nil || fs.NArg() != 0 || src.dir == "" || src.repo == "" || spec.ValidName(src.set, 50) != nil ||
		*preview == (src.approve != "") || *resume && (*preview || *interval != 0) || *format != "text" && *format != "json" {
		return gitSource{}, gitMode{}, errors.New("usage: nothing sync -dir DIR -set NAME [-repo PATH] (-preview | -approve COMMIT [-resume]) [-interval 10s..24h] [-o json]")
	}
	return src, gitMode{sync: true, resume: *resume, interval: *interval, json: *format == "json"}, nil
}

func (s gitSource) reconcile(ctx context.Context, out io.Writer, c *api.Client, mode gitMode) error {
	if c.Token == "" || strings.TrimSpace(c.Token) != c.Token {
		return errors.New("sync needs a bearer token")
	}
	if _, err := httpsRequests(ctx, c, http.MethodPost, "/v1/apply-checked"); err != nil {
		return err
	}
	// Never overlap passes, reuse an inventory or retry an uncertain write
	// on the next tick. Resolve HEAD again even for a pinned checkout.
	for {
		if err := s.run(ctx, out, c, mode); err != nil || mode.interval == 0 {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(mode.interval):
		}
	}
}

// Reports contain references, never manifests, status messages or API errors.
type gitReport struct {
	Time    time.Time `json:"time"`
	Set     string    `json:"gitset"`
	Commit  string    `json:"commit"`
	Result  string    `json:"result"`
	Missing []string  `json:"missing,omitempty"`
	Changed []string  `json:"changed,omitempty"`
	Source  []string  `json:"sourceOnly,omitempty"`
	Orphans []string  `json:"orphans,omitempty"`
	Held    []string  `json:"held,omitempty"`
}

func (r gitReport) count() int { return len(r.Missing) + len(r.Changed) + len(r.Source) }

func (r gitReport) finish(out io.Writer, mode gitMode, result string, failure error) error {
	r.Result = result
	var err error
	if mode.json {
		err = json.NewEncoder(out).Encode(r)
	} else {
		var b strings.Builder
		fmt.Fprintln(&b, "commit", r.Commit)
		for _, group := range []struct {
			label string
			refs  []string
		}{
			{"orphan", r.Orphans}, {"paused", r.Held}, {"missing", r.Missing}, {"changed", r.Changed}, {"source", r.Source},
		} {
			for _, ref := range group.refs {
				fmt.Fprintln(&b, group.label, ref)
			}
		}
		switch result {
		case "inSync":
			fmt.Fprintln(&b, "in sync")
		case "applied":
			fmt.Fprintf(&b, "applied %d changes\n", r.count())
		}
		_, err = io.WriteString(out, b.String())
	}
	return errors.Join(failure, err)
}
