package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func authCmd(ctx context.Context, out io.Writer, args []string) error {
	if len(args) != 3 || args[0] != "can-i" {
		return errors.New("usage: nothing auth can-i ACTION RESOURCE")
	}
	path, err := server.AccessPath(args[1], args[2])
	if err != nil {
		return err
	}
	// An empty override must not silently check a local administrator instead.
	if v, set := os.LookupEnv("NOTHING_TOKEN"); set && v == "" {
		return errors.New("auth can-i: NOTHING_TOKEN is empty")
	}
	f := cliSettings()
	roots, err := f.roots()
	if err != nil {
		return errors.New("auth can-i cannot load the configured CA")
	}
	return canI(ctx, out, f.client(roots), path)
}

func canI(ctx context.Context, out io.Writer, c *api.Client, path string) error {
	if c.Token == "" || strings.TrimSpace(c.Token) != c.Token {
		return errors.New("auth can-i needs a bearer token")
	}
	requests, err := httpsRequests(ctx, c, http.MethodGet, path)
	if err != nil {
		return err
	}
	hc := &http.Client{Transport: c.HTTP.Transport, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, req := range requests {
		req.Header.Set("Authorization", "Bearer "+c.Token)
		resp, err := hc.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			continue
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, 257))
		resp.Body.Close()
		switch resp.StatusCode {
		case 502, 503, 504:
			continue
		case http.StatusOK:
			var answer bytes.Buffer
			if err != nil || len(data) > 256 || json.Compact(&answer, data) != nil {
				return errors.New("invalid access check response")
			}
			switch answer.String() {
			case `{"allowed":true}`:
				_, err = fmt.Fprintln(out, "yes")
				return err
			case `{"allowed":false}`:
				fmt.Fprintln(out, "no")
				return errors.New("permission denied")
			default:
				return errors.New("invalid access check response")
			}
		default:
			return fmt.Errorf("access check failed: HTTP %d", resp.StatusCode)
		}
	}
	return errors.New("access check unavailable")
}
