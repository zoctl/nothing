package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const previewUsage = "nothing preview -app NAME -pr N -image IMAGE@sha256:HEX -domain DOMAIN [-ttl 1h] [-approve DIGEST]"

const closePreviewUsage = "nothing preview close NAME/UID -until PREVIEW_UNTIL"

func closePreview(ctx context.Context, out io.Writer, args []string, client func(string) (*api.Client, error)) error {
	usage := errors.New("usage: " + closePreviewUsage)
	if len(args) != 3 || args[1] != "-until" {
		return usage
	}
	name, id, _ := strings.Cut(args[0], "/")
	uid, err := strconv.ParseUint(id, 10, 64)
	if err != nil || uid == 0 || strconv.FormatUint(uid, 10) != id || spec.ValidName(name, 63) != nil {
		return usage
	}
	until, err := time.Parse(time.RFC3339Nano, args[2])
	if err != nil || until.IsZero() || until.UTC().Format(time.RFC3339Nano) != args[2] {
		return usage
	}
	p := server.PreviewLifetime{Name: name, UID: uid, Until: until}
	var got server.PreviewClosed
	if err := postPlan(ctx, client, "preview", server.ClosePreviewPath, p, &got); err != nil {
		return err
	}
	if !got.Closed || got.PreviewLifetime != p {
		return errors.New("unexpected close response; check the cluster before retrying")
	}
	return json.NewEncoder(out).Encode(got)
}

func previewCmd(ctx context.Context, out io.Writer, args []string, client func(string) (*api.Client, error)) error {
	if len(args) > 0 && args[0] == "close" {
		return closePreview(ctx, out, args[1:], client)
	}
	fs := flag.NewFlagSet("preview", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var p server.PreviewRequest
	fs.StringVar(&p.App, "app", "", "app and preview node label")
	fs.StringVar(&p.Domain, "domain", "", "preview host suffix")
	fs.StringVar(&p.Image, "image", "", "trusted container image by digest")
	fs.IntVar(&p.PR, "pr", 0, "pull request number")
	ttl := fs.Duration("ttl", time.Hour, "preview lifetime")
	fs.Func("approve", "create this exact plan", func(v string) error {
		if p.Approval != "" || len(v) != 64 {
			return errors.New("expected one approval digest")
		}
		p.Approval = v
		return nil
	})
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		_, err = fmt.Fprintln(out, previewUsage+"\n"+closePreviewUsage)
		return err
	} else if err != nil || fs.NArg() != 0 {
		return errors.New("usage: " + previewUsage)
	}
	p.TTL = spec.Duration(*ttl)
	plan, err := p.Plan()
	if err != nil {
		return err
	}
	if p.Approval == "" {
		return json.NewEncoder(out).Encode(plan)
	}
	if p.Approval != plan.Approval {
		return errors.New("preview approval does not match the plan")
	}
	var created server.PreviewCreated
	if err := postPlan(ctx, client, "preview", server.PreviewPath, p, &created); err != nil {
		return err
	}
	if created.Name != plan.Service.Name || created.Approval != plan.Approval || created.UID == 0 || created.Until.IsZero() {
		return errors.New("unexpected preview response; check the cluster before retrying")
	}
	return json.NewEncoder(out).Encode(created)
}

func postPlan(ctx context.Context, client func(string) (*api.Client, error), command, path string, p, result any) error {
	c, err := client(command)
	if err != nil {
		return err
	}
	if c.Token == "" || strings.TrimSpace(c.Token) != c.Token {
		return fmt.Errorf("%s needs a cluster token", command)
	}
	requests, err := httpsRequests(ctx, c, http.MethodPost, path)
	if err != nil || len(requests) == 0 {
		return fmt.Errorf("%s requires verified HTTPS server addresses", command)
	}
	// An ambiguous write may have committed. Don't replay it on failover.
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	req := requests[0]
	req.Body, req.ContentLength = io.NopCloser(bytes.NewReader(data)), int64(len(data))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.Token)
	hc := &http.Client{Transport: c.HTTP.Transport, Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("%s request failed; check the cluster before retrying", command)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned HTTP %d; check the cluster before retrying", command, resp.StatusCode)
	}
	limit := 4096
	if command == "stage" {
		limit = 8192 // Includes the generated Service and traffic policy.
	}
	data, err = io.ReadAll(io.LimitReader(resp.Body, int64(limit+1)))
	if err != nil || len(data) > limit || json.Unmarshal(data, result) != nil {
		return fmt.Errorf("unexpected %s response; check the cluster before retrying", command)
	}
	return nil
}
