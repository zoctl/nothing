package api

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// hostTransport answers for one host and hangs for any other until the
// request is given up.
type hostTransport string

func (h hostTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host != string(h) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"ok":true}`)), Request: r}, nil
}

type redirectTransport struct{ calls int }

func (tr *redirectTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	tr.calls++
	return &http.Response{StatusCode: 307, Header: http.Header{"Location": {"/v1/apply-checked"}}, Body: http.NoBody, Request: r}, nil
}
func TestObserverTLSAndNoRedirect(t *testing.T) {
	tr := &redirectTransport{}
	c := &Client{Addrs: []string{"http://cluster"}, Token: "observer-v1.test", HTTP: &http.Client{Transport: tr}}
	if _, err := c.Get(t.Context(), "/v1/status", nil); err == nil || tr.calls != 0 {
		t.Fatal("sent plaintext credential")
	}
	c.Token = PushPrefix + "test"
	if err := c.Do(t.Context(), "POST", "/v1/workflows/build/push", nil, nil); err == nil || tr.calls != 0 {
		t.Fatal("sent plaintext push credential")
	}
	c.Token = "promoter-v1.test"
	if err := c.Do(t.Context(), "POST", "/v1/routes/web/promote/41/25", nil, nil); err == nil || tr.calls != 0 {
		t.Fatal("sent plaintext promotion credential")
	}
	c.Addrs[0] = "https://cluster"
	if err := c.Do(t.Context(), "POST", "/v1/apply-checked?dry=1", struct{}{}, nil); err == nil || tr.calls != 1 {
		t.Fatal("followed redirect")
	}
}
func TestDoWithinSkipsHungServer(t *testing.T) {
	c := &Client{Addrs: []string{"http://hung", "http://good"}, HTTP: &http.Client{Transport: hostTransport("good")}}
	var out struct{ OK bool }
	start := time.Now()
	if err := c.DoWithin(context.Background(), 50*time.Millisecond, http.MethodPost, "/v1/x", map[string]int{}, &out); err != nil || !out.OK {
		t.Fatalf("DoWithin: %v, %+v", err, out)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %v", d)
	}
	// The server that answered goes first from then on.
	out.OK = false
	if err := c.DoWithin(context.Background(), 50*time.Millisecond, http.MethodGet, "/v1/x", nil, &out); err != nil || !out.OK {
		t.Fatalf("second call: %v", err)
	}
	if c.active != 1 {
		t.Fatalf("active = %d, want 1", c.active)
	}
}

func TestDoWithinStopsWithCaller(t *testing.T) {
	c := &Client{Addrs: []string{"http://a", "http://b"}, HTTP: &http.Client{Transport: hostTransport("none")}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := c.DoWithin(ctx, time.Minute, http.MethodGet, "/v1/x", nil, nil); err == nil {
		t.Fatal("want an error")
	}
}
