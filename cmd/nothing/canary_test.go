package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestCanaryCheck(t *testing.T) {
	pin := api.CanaryRevision{Name: "web", UID: 7, Generation: 2}
	var reply api.CanaryResult
	calls := 0
	c := &api.Client{Addrs: []string{"https://example.com"}, Token: "observer-v1.test"}
	c.HTTP = &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.RequestURI() != "/v1/canary/web/7/2" || r.Header.Get("Authorization") != "Bearer "+c.Token {
			t.Fatal("expected only the pinned read")
		}
		if reply.Name == "" {
			http.Error(w, "private error details", 409)
			return
		}
		json.NewEncoder(w).Encode(reply)
	})}}
	var out bytes.Buffer
	args := []string{"check", "-o", "json", "web/7/2"}
	for _, tc := range []struct {
		phase     string
		weight    int
		confirmed bool
	}{
		{"inactive", 0, false}, {"gated", 0, false}, {"measuring", 25, false},
		{"verifying", 100, false}, {"timed", 100, false}, {"rolledBack", 0, false},
		{"promoted", 100, false}, {"promoted", 100, true},
	} {
		reply = api.CanaryResult{CanaryRevision: pin, Phase: tc.phase, Weight: tc.weight, Confirmed: tc.confirmed}
		out.Reset()
		err := canaryCheck(t.Context(), &out, c, args)
		var got api.CanaryResult
		if (err == nil) != tc.confirmed || json.Unmarshal(out.Bytes(), &got) != nil || got != reply {
			t.Errorf("%+v: got %q, %v", reply, out.String(), err)
		}
	}
	out.Reset()
	if err := canaryCheck(t.Context(), &out, c, []string{"check", "web/7/2"}); err != nil || !strings.Contains(out.String(), "promoted 100% confirmed=true") {
		t.Fatal(out.String(), err)
	}
	for _, bad := range []api.CanaryResult{
		{},
		{CanaryRevision: api.CanaryRevision{Name: "web", UID: 7, Generation: 3}, Phase: "promoted", Weight: 100, Confirmed: true},
		{CanaryRevision: pin, Phase: "verifying", Weight: 100, Confirmed: true},
		{CanaryRevision: pin, Phase: "promoted", Weight: 99, Confirmed: true},
		{CanaryRevision: pin, Phase: "unknown"},
	} {
		reply = bad
		out.Reset()
		if err := canaryCheck(t.Context(), &out, c, args); err == nil || out.Len() != 0 || strings.Contains(err.Error(), "private") {
			t.Error("expected rejection without printing server details")
		}
	}
	calls = 0
	for _, arg := range []string{"web", "web/7", "web/07/2", "web/7/-1", "web/7/2?", "web/7/18446744073709551616"} {
		if err := canaryCheck(t.Context(), &out, c, []string{"check", arg}); err == nil {
			t.Errorf("accepted %q", arg)
		}
	}
	c.Addrs = append(c.Addrs, "http://example.com")
	if err := canaryCheck(t.Context(), &out, c, args); err == nil || calls != 0 {
		t.Fatal("contacted a server with invalid pins or a plain HTTP fallback")
	}
}
