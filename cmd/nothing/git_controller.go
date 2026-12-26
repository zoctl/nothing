package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/agent"
	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

type gitController struct {
	client    *api.Client
	readyTerm func() uint64
	logf      func(string, ...any)
	run       func(*gitPass, context.Context, io.Writer, *api.Client, gitSource, gitMode) error
}

func runGitController(ctx context.Context, c *api.Client, pins []agent.GitRepository, readyTerm func() uint64, logf func(string, ...any)) {
	g := gitController{client: c, readyTerm: readyTerm, logf: logf, run: (*gitPass).run}
	g.watch(ctx, pins)
}

// A new term gets fresh inventories and alert state. Join every old pass
// before starting another, even if we missed the intervening follower state.
func (g gitController) watch(ctx context.Context, pins []agent.GitRepository) {
	if _, err := httpsRequests(ctx, g.client, http.MethodPost, "/v1/apply-checked"); err != nil || len(g.client.Addrs) != 1 ||
		g.client.Token == "" || strings.TrimSpace(g.client.Token) != g.client.Token {
		g.logf("git controller: invalid server credentials or HTTPS address")
		return
	}
	watchTerms(ctx, g.readyTerm, pins, g.follow)
}

func watchTerms[P any](ctx context.Context, ready func() uint64, pins []P, follow func(context.Context, uint64, P)) {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		term := ready()
		leader, cancel := context.WithCancel(ctx)
		var passes sync.WaitGroup
		if term != 0 {
			for _, pin := range pins {
				passes.Go(func() { follow(leader, term, pin) })
			}
		}
		for ctx.Err() == nil && ready() == term {
			select {
			case <-ctx.Done():
			case <-tick.C:
			}
		}
		cancel()
		passes.Wait()
	}
}

func (g gitController) follow(ctx context.Context, term uint64, pin agent.GitRepository) {
	action := "-preview"
	if pin.ApprovedCommit != "" {
		action = "-reconcile"
	}
	s, mode, err := parseSync([]string{"-repository", pin.Pin, action, "-watch", "-o", "json"})
	if err != nil {
		return
	}
	current := func() bool { return ctx.Err() == nil && g.readyTerm() == term }
	interval := time.Minute // retry unreadable pins without a hot loop
	var alerts gitAlerts
	for current() {
		p := &gitPass{base: g.client.HTTP.Transport, current: current}
		c := &api.Client{Addrs: g.client.Addrs, Token: g.client.Token, HTTP: &http.Client{Transport: p, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
		src, m := s, mode
		var out gitPassReport
		if m.repository.load(ctx, c, &src, &m) == nil {
			interval = m.interval
			if m.remote.protocol == "https" && src.approve == pin.ApprovedCommit && current() {
				m.alerts = &alerts
				err = g.run(p, ctx, &out, c, src, m)
				if err != nil && out.Result != "blocked" && out.Result != "unconfirmed" {
					out = gitPassReport{}
				}
			}
		}
		if !current() {
			return
		}
		out.log(g.logf, s.set)
		if out.Result == "unconfirmed" {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// Fence every API call, particularly the write after a slow fetch. Mark
// requests as already forwarded so a demoted server cannot proxy a write.
type gitPass struct {
	base     http.RoundTripper
	current  func() bool
	approved bool
}

func (p *gitPass) RoundTrip(r *http.Request) (*http.Response, error) {
	return controllerRequest(p.base, r, p.current(), p.approved, "git-controller")
}

func controllerRequest(base http.RoundTripper, r *http.Request, current, approved bool, controller string) (*http.Response, error) {
	write := r.Method == http.MethodPost && r.URL.Query().Get("dry") != "1"
	if !current || write && (!approved || r.URL.Path != "/v1/apply-checked") {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, errors.New("controller pass no longer confirmed")
	}
	req := r.Clone(r.Context())
	req.Header.Set("X-Nothing-Forwarded", controller)
	return base.RoundTrip(req)
}

func (p *gitPass) run(ctx context.Context, out io.Writer, c *api.Client, src gitSource, mode gitMode) error {
	// Only the checked writer can apply. gitSource.run rechecks the remote
	// tip after preview, and the transport fences each call against term loss.
	p.approved = src.approve != "" && mode.remote != nil && mode.repository != nil && mode.repository.auto
	return src.run(ctx, out, c, mode)
}

// Consume exactly one expected ls-remote line, without buffering the reply.
type gitTip string

func (t *gitTip) Write(b []byte) (int, error) {
	if !strings.HasPrefix(string(*t), string(b)) {
		return 0, errors.New("unexpected Git tip")
	}
	*t = (*t)[len(b):]
	return len(b), nil
}

// gitReport.finish emits one JSON record. Never log its raw bytes, object
// references, command errors or API responses, even on a failed comparison.
type gitPassReport struct{ gitReport }

func (r *gitPassReport) Write(b []byte) (int, error) {
	var report gitReport
	if len(b) > 256<<10 || json.Unmarshal(b, &report) != nil || !spec.ValidGitID(report.Commit) {
		return 0, errors.New("invalid Git report")
	}
	r.gitReport = report
	return len(b), nil
}

func (r gitPassReport) log(logf func(string, ...any), set string) {
	switch r.Result {
	case "inSync", "preview", "applied", "blocked", "unconfirmed":
	default:
		logf("gitset=%s result=failed alert=failed", set)
		return
	}
	switch r.Alert {
	case "drift", "resolved", "blocked", "unconfirmed":
	default:
		r.Alert = "none"
	}
	logf("gitset=%s commit=%s result=%s alert=%s missing=%d changed=%d sourceOnly=%d orphans=%d held=%d",
		set, r.Commit, r.Result, r.Alert, len(r.Missing), len(r.Changed), len(r.Source), len(r.Orphans), len(r.Held))
}
