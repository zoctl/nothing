package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestEventsPromoter(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `[{"object":"Route/web","type":"canaryApproved","approver":"release"},{"object":"Instance/web-1","type":"restarted","decision":"exit","node":"a"}]`)
	})
	c := &api.Client{Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	for _, args := range [][]string{nil, {"-o", "json"}} {
		var out bytes.Buffer
		if err := events(t.Context(), &out, c, args); err != nil {
			t.Fatal(err)
		}
		if len(args) == 0 {
			if !strings.Contains(out.String(), "canaryApproved by release") || !strings.Contains(out.String(), "restarted decision=exit node=a") {
				t.Fatal(out.String())
			}
			continue
		}
		var rows []struct{ Approver, Decision, Node string }
		if json.Unmarshal(out.Bytes(), &rows) != nil || len(rows) != 2 || rows[0].Approver != "release" || rows[1].Decision != "exit" || rows[1].Node != "a" {
			t.Fatal(out.String())
		}
	}
}

func TestEventsRaft(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("object") != "Raft/cluster" {
			t.Fatal(r.URL)
		}
		fmt.Fprint(w, `[{"object":"Raft/cluster","type":"voterAdded","term":4,"memberID":"9007199254740993"}]`)
	})
	c := &api.Client{Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	if err := events(t.Context(), &out, c, []string{"--object", "Raft/cluster"}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(strings.Fields(out.String()), " "), "Raft/cluster - voterAdded term=4 memberID=9007199254740993") {
		t.Fatal(out.String())
	}
}

func TestEventsCLI(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/v1/events" || r.URL.Query().Get("since") != "30m" || r.URL.Query().Get("object") != "Job/build" {
			t.Fatal(r.Method, r.URL)
		}
		fmt.Fprint(w, `[{"index":7,"time":"2026-03-01T12:00:00Z","object":"Job/build","uid":4,"generation":1,"type":"succeeded"}]`)
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	args := []string{"--since", "30m", "--object=Job/build"}
	if err := events(t.Context(), &out, c, args); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(strings.Fields(out.String()), " "), "7 2026-03-01T12:00:00Z Job/build 1 succeeded") {
		t.Fatal(out.String())
	}
	out.Reset()
	if err := events(t.Context(), &out, c, append(args, "-o", "json")); err != nil {
		t.Fatal(err)
	}
	var list []struct {
		Type, Object string
		Index        uint64
	}
	if json.Unmarshal(out.Bytes(), &list) != nil || len(list) != 1 || list[0].Index != 7 || list[0].Object != "Job/build" || list[0].Type != "succeeded" {
		t.Fatal(out.String())
	}
	for _, bad := range [][]string{{"extra"}, {"-o", "yaml"}, {"--since"}} {
		if events(t.Context(), &out, c, bad) == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}
