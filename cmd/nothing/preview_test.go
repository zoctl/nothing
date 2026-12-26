package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestPreviewCloseCommand(t *testing.T) {
	var out bytes.Buffer
	const stamp = "2030-01-01T00:00:00.123456789Z"
	for _, bad := range [][]string{{"web/01", "-until", stamp}, {"web/0", "-until", stamp}, {"web", "-until", stamp}, {"web/1"}, {"web/1", "-until", "now"}, {"web/1", "-until", stamp, "-approve", "extra"}} {
		if err := previewCmd(t.Context(), &out, append([]string{"close"}, bad...), nil); err == nil || out.Len() != 0 {
			t.Fatal("accepted", bad)
		}
	}
	until, _ := time.Parse(time.RFC3339Nano, stamp)
	pin := server.PreviewLifetime{Name: "pr-42-web-abc1abc1abc1", UID: 9007199254740993, Until: until}
	reply := server.PreviewClosed{PreviewLifetime: pin, Closed: true}
	calls, status := 0, 200
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var got server.PreviewLifetime
		if r.Method != "POST" || r.URL.Path != server.ClosePreviewPath || json.NewDecoder(r.Body).Decode(&got) != nil || got != pin {
			t.Fatal("wrong close request")
		}
		if status != 200 {
			w.WriteHeader(status)
			w.Write([]byte("private detail"))
			return
		}
		json.NewEncoder(w).Encode(reply)
	})}
	c := &api.Client{HTTP: &http.Client{Transport: tr}, Addrs: []string{"https://cluster.example.com", "https://other.example.com"}, Token: "fixture"}
	run := func() error {
		out.Reset()
		return previewCmd(t.Context(), &out, []string{"close", pin.Name + "/9007199254740993", "-until", stamp}, func(string) (*api.Client, error) { return c, nil })
	}
	if err := run(); err != nil || !strings.Contains(out.String(), `"uid":"9007199254740993"`) {
		t.Fatal("close", err)
	}
	reply.Closed = false
	if err := run(); err == nil || out.Len() != 0 {
		t.Fatal("missing confirmation")
	}
	reply.Closed = true
	reply.UID++
	if err := run(); err == nil || out.Len() != 0 {
		t.Fatal("wrong receipt")
	}
	status = 409
	if err := run(); err == nil || strings.Contains(err.Error(), "private detail") || out.Len() != 0 || calls != 4 {
		t.Fatal("retried or exposed a conflict", calls)
	}
}

func TestPreviewCommand(t *testing.T) {
	args := []string{"-app", "web", "-pr", "42", "-domain", "preview.example.com", "-image", "registry.example.com/org/app@sha256:" + strings.Repeat("abc1", 16)}
	var out bytes.Buffer
	if err := previewCmd(t.Context(), &out, args, nil); err != nil {
		t.Fatal(err)
	}
	var plan server.PreviewPlan
	if err := json.Unmarshal(out.Bytes(), &plan); err != nil || plan.TTL.D() != time.Hour || len(plan.Approval) != 64 || plan.Service.Name != "pr-42-web-abc1abc1abc1" {
		t.Fatal("bad plan", err)
	}
	approved := append(args, "-approve", plan.Approval)
	for _, extra := range [][]string{{"-approve", ""}, {"-approve", plan.Approval}, {"-ttl", "30m"}, {"-domain", "different.example.com"}, {"-pr", "43"}, {"-image", args[7][:len(args[7])-1] + "2"}} {
		out.Reset()
		if err := previewCmd(t.Context(), &out, append(approved, extra...), nil); err == nil || out.Len() != 0 {
			t.Fatalf("accepted %v", extra)
		}
	}
	calls := 0
	response := server.PreviewCreated{Name: plan.Service.Name, Approval: plan.Approval, UID: 10, Until: time.Now().UTC().Add(time.Hour)}
	var status int
	var suffix string
	transport := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var p server.PreviewRequest
		if r.Method != "POST" || r.URL.Path != server.PreviewPath || r.Header.Get("Authorization") != "Bearer fixture" || json.NewDecoder(r.Body).Decode(&p) != nil || p.Approval != plan.Approval {
			t.Fatal("bad request")
		}
		if got, err := p.Plan(); err != nil || got.Approval != plan.Approval {
			t.Fatal("sent a different plan")
		}
		if status != 0 {
			w.Header().Set("Location", "https://cluster.example.com/replay")
			w.WriteHeader(status)
			return
		}
		json.NewEncoder(w).Encode(response)
		w.Write([]byte(suffix))
	})}
	c := &api.Client{HTTP: &http.Client{Transport: transport}, Addrs: []string{"https://cluster.example.com", "http://other.example.com"}, Token: "fixture"}
	run := func() error {
		out.Reset()
		return previewCmd(t.Context(), &out, approved, func(string) (*api.Client, error) { return c, nil })
	}
	if err := run(); err == nil || calls != 0 {
		t.Fatal("accepted HTTP failover")
	}
	c.Addrs[1] = "https://other.example.com"
	c.Token = ""
	if err := run(); err == nil || calls != 0 {
		t.Fatal("accepted missing token")
	}
	c.Token = "fixture"
	var got server.PreviewCreated
	if err := run(); err != nil || calls != 1 || json.Unmarshal(out.Bytes(), &got) != nil || got != response {
		t.Fatal("create", err)
	}
	for _, status = range []int{307, 503, 409} {
		before := calls
		if err := run(); err == nil || calls != before+1 || out.Len() != 0 {
			t.Fatalf("retried or accepted HTTP %d", status)
		}
	}
	status = 0
	for _, suffix = range []string{"{}", strings.Repeat(" ", 4096)} {
		if err := run(); err == nil || out.Len() != 0 {
			t.Fatal("accepted trailing response")
		}
	}
	suffix = ""
	response.UID = 0
	if err := run(); err == nil || out.Len() != 0 {
		t.Fatal("accepted incomplete result")
	}
}
