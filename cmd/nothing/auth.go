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
)

func authCmd(ctx context.Context, out io.Writer, args []string) error {
	if len(args) > 0 && args[0] == "service-account" {
		return mintServiceAccount(ctx, out, args[1:])
	}
	if len(args) != 3 || args[0] != "can-i" {
		return errors.New("usage: nothing auth can-i ACTION RESOURCE")
	}
	path, err := server.AccessPath(args[1], args[2])
	if err != nil {
		return err
	}
	c, err := bearerClient("auth can-i")
	if err != nil {
		return err
	}
	return canI(ctx, out, c, path)
}

func mintServiceAccount(ctx context.Context, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("auth service-account mint", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var roles, reads, deploys stringFlags
	fs.Var(&roles, "roles", "private operatorRolesFile")
	fs.Var(&reads, "allow", "one read: status, metrics or targets")
	fs.Var(&deploys, "deploy", "namespace/service/uid/version/sha256")
	ttl := fs.Duration("ttl", 5*time.Minute, "credential lifetime")
	if len(args) == 0 || args[0] != "mint" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 || len(roles) != 1 || len(reads)+len(deploys) != 1 {
		return errors.New("usage: nothing auth service-account mint -roles FILE (-allow READ | -deploy NS/SERVICE/UID/VERSION/SHA256) [-ttl 5m] sa-NAME")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	action, scope := "get", reads
	if len(deploys) != 0 {
		action, scope = "deploy", deploys
	}
	c, err := bearerClient("auth service-account mint")
	if err != nil {
		return err
	}
	credential, err := server.ServiceAccountToken(c.Token, roles[0], fs.Arg(0), action, scope[0], *ttl)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, credential)
	return err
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
