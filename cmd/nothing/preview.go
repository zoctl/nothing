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
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const previewUsage = "nothing preview -app NAME -pr N -image IMAGE@sha256:HEX -domain DOMAIN [-ttl 1h] [-approve DIGEST]"

func previewCmd(ctx context.Context, out io.Writer, args []string, client func(string) (*api.Client, error)) error {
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
		_, err = fmt.Fprintln(out, previewUsage)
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
	c, err := client("preview")
	if err != nil {
		return err
	}
	if c.Token == "" || strings.TrimSpace(c.Token) != c.Token {
		return errors.New("preview needs a cluster token")
	}
	requests, err := httpsRequests(ctx, c, http.MethodPost, server.PreviewPath)
	if err != nil || len(requests) == 0 {
		return errors.New("preview requires verified HTTPS server addresses")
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
		return errors.New("preview request failed; check the cluster before retrying")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("preview returned HTTP %d; check the cluster before retrying", resp.StatusCode)
	}
	var created server.PreviewCreated
	data, err = io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(data) > 4096 || json.Unmarshal(data, &created) != nil ||
		created.Name != plan.Service.Name || created.Approval != plan.Approval || created.UID == 0 || created.Until.IsZero() {
		return errors.New("unexpected preview response; check the cluster before retrying")
	}
	return json.NewEncoder(out).Encode(created)
}
