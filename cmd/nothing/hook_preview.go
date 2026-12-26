package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const hookPreviewUsage = "nothing hook preview -socket PATH -state DIR -repo OWNER/REPO -base BRANCH -pr N -head COMMIT\n" +
	"                       -app NAME -image IMAGE@sha256:HEX -domain DOMAIN -ttl DURATION -approve DIGEST"

type hookPreview struct {
	base, head, name string
	request          server.PreviewRequest
}

func (h *pushHook) parsePreview(args []string) (string, error) {
	var p hookPreview
	var socket, number, ttl string
	fs := flag.NewFlagSet("hook preview", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	pin := func(name string, dest *string) {
		fs.Func(name, "", func(s string) error {
			if s == "" || *dest != "" {
				return errors.New("expected one value")
			}
			*dest = s
			return nil
		})
	}
	pin("socket", &socket)
	pin("state", &h.state)
	pin("repo", &h.repo)
	pin("base", &p.base)
	pin("head", &p.head)
	pin("pr", &number)
	pin("app", &p.request.App)
	pin("image", &p.request.Image)
	pin("domain", &p.request.Domain)
	pin("ttl", &ttl)
	pin("approve", &p.request.Approval)
	parseErr := fs.Parse(args)
	if errors.Is(parseErr, flag.ErrHelp) {
		return "", parseErr
	}
	pr, err := strconv.Atoi(number)
	d, durationErr := time.ParseDuration(ttl)
	if parseErr != nil || fs.NArg() != 0 || err != nil || strconv.Itoa(pr) != number || durationErr != nil ||
		!hookRepo.MatchString(h.repo) || strings.HasSuffix(h.repo, "/.") || strings.HasSuffix(h.repo, "/..") ||
		!gitBranch(p.base) || !hookSHA.MatchString(p.head) || strings.Trim(p.head, "0") == "" {
		return "", errors.New("usage: " + hookPreviewUsage)
	}
	p.request.PR, p.request.TTL = pr, spec.Duration(d)
	plan, err := p.request.Plan()
	if err != nil || p.request.Approval != plan.Approval {
		return "", errors.New("hook preview needs an exact approved preview plan")
	}
	p.name = plan.Service.Name
	h.preview = &p
	return socket, nil
}

func hookPreviewClient() (*api.Client, error) {
	// Never discover a full cluster credential from agent config.
	token := os.Getenv("NOTHING_PREVIEW_TOKEN")
	if app, _ := server.PreviewTarget(token); app == "" || token == os.Getenv("NOTHING_HOOK_SECRET") || os.Getenv("NOTHING_TOKEN") != "" || os.Getenv("NOTHING_RUN_TOKEN") != "" {
		return nil, errors.New("hook preview needs a separate NOTHING_PREVIEW_TOKEN with NOTHING_TOKEN and NOTHING_RUN_TOKEN unset")
	}
	return hookHTTPS(token)
}

// encoding/json merges duplicate fields and matches struct fields ignoring case.
// Require distinct lowercase GitHub keys, including in nested objects.
var hookPreviewKey = regexp.MustCompile(`^[a-z0-9_+.-]+$`)

func hookPreviewJSON(d *json.Decoder, depth int) bool {
	t, err := d.Token()
	if err != nil || depth > 64 {
		return false
	}
	if t != json.Delim('{') && t != json.Delim('[') {
		return true
	}
	seen := make(map[string]bool)
	for d.More() {
		if t == json.Delim('{') {
			key, err := d.Token()
			s, ok := key.(string)
			if err != nil || !ok || seen[s] || !hookPreviewKey.MatchString(s) {
				return false
			}
			seen[s] = true
		}
		if !hookPreviewJSON(d, depth+1) {
			return false
		}
	}
	_, err = d.Token()
	return err == nil
}

type hookPRRepo struct {
	ID       int64  `json:"id"`
	FullName string `json:"full_name"`
	Fork     *bool  `json:"fork"`
}

func (h *pushHook) servePreview(w http.ResponseWriter, r *http.Request, body []byte) {
	var event struct {
		Action     string          `json:"action"`
		After      json.RawMessage `json:"after"`
		Number     int             `json:"number"`
		Repository hookPRRepo      `json:"repository"`
		PR         struct {
			Number    int             `json:"number"`
			State     string          `json:"state"`
			Draft     *bool           `json:"draft"`
			Merged    *bool           `json:"merged"`
			ClosedAt  json.RawMessage `json:"closed_at"`
			MergedAt  json.RawMessage `json:"merged_at"`
			UpdatedAt time.Time       `json:"updated_at"`
			Base      struct {
				Ref  string     `json:"ref"`
				Repo hookPRRepo `json:"repo"`
			} `json:"base"`
			Head struct {
				SHA  string     `json:"sha"`
				Repo hookPRRepo `json:"repo"`
			} `json:"head"`
		} `json:"pull_request"`
	}
	if json.Unmarshal(body, &event) != nil || !hookPreviewJSON(json.NewDecoder(bytes.NewReader(body)), 0) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	p, pr := h.preview, event.PR
	var after string
	validAction := (event.Action == "opened" || event.Action == "reopened") && event.After == nil ||
		event.Action == "synchronize" && json.Unmarshal(event.After, &after) == nil && after == p.head
	age := time.Since(pr.UpdatedAt)
	if !validAction || pr.State != "open" || pr.Draft == nil || *pr.Draft || pr.Merged == nil || *pr.Merged ||
		string(pr.ClosedAt) != "null" || string(pr.MergedAt) != "null" || age > 5*time.Minute || age < -time.Minute ||
		event.Number != p.request.PR || pr.Number != event.Number || pr.Base.Ref != p.base || pr.Head.SHA != p.head {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	for _, repo := range []hookPRRepo{event.Repository, pr.Base.Repo, pr.Head.Repo} {
		if repo.FullName != h.repo || repo.ID <= 0 || repo.ID != event.Repository.ID || repo.Fork == nil || *repo.Fork {
			w.WriteHeader(http.StatusForbidden)
			return
		}
	}
	if !h.claim(w, body) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	var got server.PreviewCreated
	client := func(string) (*api.Client, error) { return h.client, nil }
	if err := postPlan(ctx, client, "preview", server.PreviewPath, p.request, &got); err != nil ||
		got.Name != p.name || got.Approval != p.request.Approval || got.UID == 0 || got.Until.IsZero() {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}
