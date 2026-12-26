// Package api is the HTTP client for the cluster's API, used by the CLI
// and by node agents.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// RestorePath pins a rollback to the reviewed object. Callers must not fall
// back to /rollback if an older server doesn't recognize the path.
func RestorePath(kind, name string, uid, version, generation uint64) (string, error) {
	if !slices.Contains(spec.Applied, kind) || kind == spec.KindSecret || spec.ValidName(name, 63) != nil || uid == 0 || version == 0 || generation == 0 {
		return "", errors.New("expected a non-Secret applied object and positive UID, version and target generation")
	}
	return fmt.Sprintf("/v1/objects/%s/%s/restore/%d/%d/%d", kind, name, uid, version, generation), nil
}

// CheckedRunPath is separate from /run so an older server can't silently
// ignore the pins and start the current Workflow by name.
func CheckedRunPath(name string, uid, version uint64) (string, error) {
	if spec.ValidName(name, spec.MaxWorkflowName) != nil || uid == 0 || version == 0 {
		return "", errors.New("expected a Workflow name and positive UID and version")
	}
	return fmt.Sprintf("/v1/workflows/%s/run/%d/%d", name, uid, version), nil
}

// TrialCheck confirms a bootstrap watch against a fresh quorum. An omitted
// assignment count must never look like an empty node.
type TrialCheck struct {
	Node        string `json:"node"`
	UID         uint64 `json:"uid"`
	Version     uint64 `json:"version"`
	WatchIndex  uint64 `json:"watchIndex"`
	Cordoned    bool   `json:"cordoned"`
	Assignments *int   `json:"assignments"`
}

// UpgradeNode is a leader's point-in-time view, not a restart grant.
type UpgradeNode struct {
	Node  *spec.Node `json:"node"`
	Fresh bool       `json:"fresh"`
}

// Error is a non-2xx answer.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("%d: %s", e.Status, e.Message) }

// IsNotFound reports a 404.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

type Client struct {
	Addrs  []string // base URLs, e.g. https://10.0.0.1:4650; tried in turn
	HTTP   *http.Client
	Token  string
	mu     sync.Mutex
	active int
}

// HTTPSRequests validates all origins before sending any credentials, even on failover.
func (c *Client) HTTPSRequests(ctx context.Context, method, path string) ([]*http.Request, error) {
	if tr, ok := c.HTTP.Transport.(*http.Transport); ok && tr.TLSClientConfig != nil && tr.TLSClientConfig.InsecureSkipVerify {
		return nil, errors.New("requires TLS verification")
	}
	var requests []*http.Request
	for _, base := range c.Addrs {
		req, err := http.NewRequestWithContext(ctx, method, base, nil)
		if err != nil {
			return nil, errors.New("invalid server address")
		}
		u := req.URL
		if u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
			(u.Path != "" && u.Path != "/") || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, errors.New("requires HTTPS server addresses")
		}
		u.Path, u.RawQuery, _ = strings.Cut(path, "?")
		requests = append(requests, req)
	}
	return requests, nil
}

// IsObserver selects the restricted read protocol. Only the server can
// verify the signature, scope and expiry.
func (c *Client) IsObserver() bool { return strings.HasPrefix(c.Token, "observer-v1.") }

// Do sends in as JSON (when not nil) and decodes the answer into out (when
// not nil). A server that can't be reached, or answers 502 to 504, is
// skipped for the next one.
func (c *Client) Do(ctx context.Context, method, path string, in, out any) error {
	_, err := c.do(ctx, 0, method, path, in, out)
	return err
}

// DoWithin is Do giving each server at most d: one that takes the
// request and never answers (its disk stalled) is skipped for the next
// instead of holding the call up until ctx ends.
func (c *Client) DoWithin(ctx context.Context, d time.Duration, method, path string, in, out any) error {
	_, err := c.do(ctx, d, method, path, in, out)
	return err
}

// Skip makes the next call start at the server after the one that
// answered last, for a caller that answer was no use to.
func (c *Client) Skip() {
	c.mu.Lock()
	c.active = (c.active + 1) % max(len(c.Addrs), 1)
	c.mu.Unlock()
}

// Get is a GET that also returns the state index the answer is from, for
// blocking queries with ?index=.
func (c *Client) Get(ctx context.Context, path string, out any) (uint64, error) {
	return c.do(ctx, 0, http.MethodGet, path, nil, out)
}

const NamespaceAdminPrefix = "namespace-admin-v1."
const PushPrefix = "push-v1."

func (c *Client) do(ctx context.Context, d time.Duration, method, path string, in, out any) (uint64, error) {
	if strings.HasPrefix(c.Token, NamespaceAdminPrefix) || strings.HasPrefix(c.Token, PushPrefix) {
		if _, err := c.HTTPSRequests(ctx, method, path); err != nil {
			return 0, err
		}
	}
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return 0, err
		}
	}
	if len(c.Addrs) == 0 {
		return 0, errors.New("no server addresses")
	}
	c.mu.Lock()
	start := c.active
	c.mu.Unlock()
	var last error
	for i := range c.Addrs {
		k := (start + i) % len(c.Addrs)
		actx, cancel := ctx, context.CancelFunc(func() {})
		if d > 0 {
			actx, cancel = context.WithTimeout(ctx, d)
		}
		idx, err := c.once(actx, c.Addrs[k], method, path, body, out)
		cancel()
		var ae *Error
		if err == nil || (errors.As(err, &ae) && ae.Status < 502) || ctx.Err() != nil {
			if err == nil {
				c.mu.Lock()
				c.active = k
				c.mu.Unlock()
			}
			return idx, err
		}
		last = err
	}
	return 0, last
}

func (c *Client) once(ctx context.Context, base, method, path string, body []byte, out any) (uint64, error) {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(base, "/")+path, r)
	if err != nil {
		return 0, err
	}
	if strings.HasPrefix(c.Token, "promoter-v1.") && req.URL.Scheme != "https" {
		return 0, errors.New("promoter credentials require HTTPS")
	}
	if c.IsObserver() && req.URL.Scheme != "https" {
		return 0, errors.New("observer credentials require HTTPS")
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	// A redirect could forward credentials or replay a dry run as a write.
	client := *c.HTTP
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	idx, _ := strconv.ParseUint(resp.Header.Get("X-Nothing-Index"), 10, 64)
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error string `json:"error"`
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if json.Unmarshal(b, &e) != nil || e.Error == "" {
			e.Error = strings.TrimSpace(string(b))
		}
		return idx, &Error{Status: resp.StatusCode, Message: e.Error}
	}
	if out == nil {
		return idx, nil
	}
	if w, ok := out.(io.Writer); ok {
		_, err := io.Copy(w, resp.Body)
		return idx, err
	}
	return idx, json.NewDecoder(resp.Body).Decode(out)
}
