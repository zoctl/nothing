package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func snapshotClient() (*api.Client, error) {
	return snapshotHTTP(cliSettings())
}

func snapshotHTTP(f found) (*api.Client, error) {
	pool, err := f.roots()
	if err != nil {
		return nil, errors.New("online snapshot cannot load the configured CA")
	}
	return f.client(pool), nil
}

// Only try explicitly configured HTTPS origins, without the general API's
// redirects, error bodies or streaming retries.
func onlineSnapshot(ctx context.Context, c *api.Client) ([]byte, error) {
	if strings.TrimSpace(c.Token) == "" || server.IsWorkerToken(c.Token) {
		return nil, errors.New("online snapshot requires a cluster or backup token")
	}
	if tr, ok := c.HTTP.Transport.(*http.Transport); ok && tr.TLSClientConfig != nil && tr.TLSClientConfig.InsecureSkipVerify {
		return nil, errors.New("online snapshot requires TLS verification")
	}
	var requests []*http.Request
	for _, base := range c.Addrs {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base, nil)
		if err != nil {
			return nil, errors.New("invalid snapshot server address")
		}
		u := req.URL
		if u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
			(u.Path != "" && u.Path != "/") || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, errors.New("online snapshot requires HTTPS server addresses")
		}
		u.Path = "/v1/snapshot"
		requests = append(requests, req)
	}
	hc := &http.Client{
		Transport:     c.HTTP.Transport,
		Timeout:       2 * time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	for _, req := range requests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+c.Token)
		resp, err := hc.Do(req)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			continue
		}
		var raw []byte
		if resp.StatusCode == http.StatusOK && ctx.Err() == nil {
			raw, err = readOnlineSnapshot(resp, maxCheckpoint)
		}
		resp.Body.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		switch resp.StatusCode {
		case http.StatusOK:
			return raw, err
		case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			continue
		default:
			return nil, fmt.Errorf("online snapshot failed: HTTP %d", resp.StatusCode)
		}
	}
	return nil, errors.New("online snapshot: no leader available at the configured addresses")
}

func readOnlineSnapshot(resp *http.Response, limit int64) ([]byte, error) {
	if resp.ContentLength > limit {
		return nil, errors.New("snapshot input too large")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if int64(len(raw)) > limit {
		return nil, errors.New("snapshot input too large")
	}
	if err != nil || (resp.ContentLength >= 0 && int64(len(raw)) != resp.ContentLength) {
		return nil, errors.New("incomplete online snapshot")
	}
	return raw, nil
}
