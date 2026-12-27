package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/web"
)

func servePR(ctx context.Context, out io.Writer, args []string, transport http.RoundTripper) error {
	fs := flag.NewFlagSet("pr serve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	socket := fs.String("socket", "", "private socket path")
	repo := fs.String("repo", "", "GitHub repository")
	base := fs.String("base", "", "base branch")
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		_, err = fmt.Fprintln(out, prServeUsage)
		return err
	} else if err != nil || fs.NArg() != 0 || !filepath.IsAbs(*socket) || !validPRTarget(*repo, *base) {
		return errors.New("usage: " + prServeUsage)
	}
	token, err := prToken()
	if err != nil {
		return err
	}
	return web.ServePrivate(ctx, *socket, prBroker(*repo, *base, token, transport))
}

// The socket is a capability to open drafts in one repository. Never proxy
// arbitrary requests or accept a title, URL or GitHub payload from the client.
type prInput struct{ Repo, Base, Commit, Topic, Approval string }

func (in prInput) plan() prPlan {
	return prPlan{Repo: in.Repo, BaseSHA: in.Commit, Request: draftPR{Base: in.Base, Head: in.Topic}}
}

func prBroker(repo, base, token string, transport http.RoundTripper) http.Handler {
	var busy sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in prInput
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
		d.DisallowUnknownFields()
		if r.Method != "POST" || r.URL.RequestURI() != "/draft" || r.Header.Get("Content-Type") != "application/json" ||
			d.Decode(&in) != nil || d.Decode(new(any)) != io.EOF || in.Repo != repo || in.Base != base ||
			!in.plan().valid() || in.Approval != "" && len(in.Approval) != 64 {
			w.WriteHeader(400)
			return
		}
		if !busy.TryLock() {
			w.WriteHeader(429)
			return
		}
		defer busy.Unlock()
		ctx, cancel := context.WithTimeout(r.Context(), 14*time.Second)
		defer cancel()
		p := in.plan()
		number, err := p.run(ctx, token, in.Approval, transport)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(web.DraftResult{HeadSHA: p.HeadSHA, Approval: p.Approval, Number: number})
	})
}

func prTransport(socket string) http.RoundTripper {
	return &http.Transport{
		DisableKeepAlives: true, MaxResponseHeaderBytes: 8192,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}
}

func prClient(transport http.RoundTripper, links web.GitHubLinks) web.DraftFunc {
	client := &http.Client{
		Transport: transport, Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, commit, topic, approval string) (web.DraftResult, error) {
		in := prInput{links.Repo, links.Base, commit, topic, approval}
		b, _ := json.Marshal(in)
		req, err := http.NewRequestWithContext(ctx, "POST", "http://broker/draft", bytes.NewReader(b))
		if err != nil {
			return web.DraftResult{}, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return web.DraftResult{}, err
		}
		defer resp.Body.Close()
		var result web.DraftResult
		data, err := io.ReadAll(io.LimitReader(resp.Body, 1025))
		if resp.StatusCode != 200 || err != nil || len(data) > 1024 || json.Unmarshal(data, &result) != nil ||
			!hookSHA.MatchString(result.HeadSHA) || strings.Trim(result.HeadSHA, "0") == "" || result.HeadSHA == commit {
			return web.DraftResult{}, errors.New("invalid draft response")
		}
		p := in.plan()
		p.HeadSHA = result.HeadSHA
		p.seal()
		if result.Approval != p.Approval || approval == "" && result.Number != 0 || approval != "" && (result.Number <= 0 || approval != result.Approval) {
			return web.DraftResult{}, errors.New("unexpected draft confirmation")
		}
		return result, nil
	}
}
