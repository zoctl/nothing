package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/server"
)

func TestPreemptCommand(t *testing.T) {
	const prefix = "2000000000."
	plan := prefix + strings.Repeat("a", 64)
	var out bytes.Buffer
	calls := 0
	result := server.PreemptResult{Preemption: ctrl.Preemption{Service: "web", Instance: "cache-1", Owner: "cache", UID: 9, Node: "n1", Remaining: 1, MinAvailable: 1}, Approval: plan}
	transport := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var p server.PreemptRequest
		if r.Method != "POST" || r.URL.Path != server.PreemptPath || json.NewDecoder(r.Body).Decode(&p) != nil || p.Service != "web" || p.Instance != "cache-1" || p.Approval != plan && calls > 1 || p.Approval != "" && calls == 1 {
			t.Fatal("wrong request")
		}
		json.NewEncoder(w).Encode(result)
	})}
	c := &api.Client{HTTP: &http.Client{Transport: transport}, Addrs: []string{"https://cluster.example.com"}, Token: "fixture"}
	run := func(args ...string) error {
		out.Reset()
		return preemptCmd(t.Context(), &out, args, func(string) (*api.Client, error) { return c, nil })
	}
	for _, bad := range []string{"", prefix, "x", prefix + strings.Repeat("A", 64)} {
		if err := run("web", "cache-1", "-approve", bad); err == nil || calls != 0 {
			t.Fatal("accepted malformed approval")
		}
	}
	if err := run("web", "cache-1"); err != nil || !strings.Contains(out.String(), plan) {
		t.Fatal(err)
	}
	if err := run("web", "cache-1", "-approve", plan); err == nil || out.Len() != 0 {
		t.Fatal("mistook preview for accepted stop")
	}
	result.Requested = true
	if err := run("web", "cache-1", "-approve", plan); err != nil || calls != 3 || !strings.Contains(out.String(), `"requested":true`) {
		t.Fatal(err)
	}
}
