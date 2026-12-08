package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// run sends a key and a priority, says when the key came to a run that
// was there, and falls back to a schedule when there's no workflow.
func TestRunCmd(t *testing.T) {
	var got []server.RunRequest
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/workflows/q/run":
			var req server.RunRequest
			json.NewDecoder(r.Body).Decode(&req)
			got = append(got, req)
			json.NewEncoder(w).Encode(server.RunStarted{Run: "q-1", Existing: len(got) > 1})
		case r.URL.Path == "/v1/workflows/nightly/run" || r.URL.Path == "/v1/objects/Workflow/nightly":
			http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/schedules/nightly/run":
			w.Write([]byte(`{"job":"nightly-1"}`))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
		}
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	ctx := context.Background()
	var out bytes.Buffer
	for range 2 {
		if err := runCmd(ctx, &out, c, []string{"-k", "item-1", "-p", "5", "-i", "item=1", "q"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := runCmd(ctx, &out, c, []string{"nightly"}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Key != "item-1" || got[0].Priority != 5 || got[0].Inputs["item"] != "1" {
		t.Fatalf("%+v", got)
	}
	want := "Run/q-1 created\nRun/q-1 unchanged, it has the key item-1\nJob/nightly-1 created\n"
	if out.String() != want {
		t.Fatalf("%q, want %q", out.String(), want)
	}
}

// delete -l deletes every object of the kind with the labels.
func TestDeleteSelector(t *testing.T) {
	var deleted []string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/objects/runs":
			if r.URL.Query().Get("selector") != "workflow=q" {
				t.Errorf("selector %q", r.URL.Query().Get("selector"))
			}
			json.NewEncoder(w).Encode([]*spec.Object{{Meta: spec.Meta{Kind: spec.KindRun, Name: "q-1"}}, {Meta: spec.Meta{Kind: spec.KindRun, Name: "q-2"}}})
		case r.Method == http.MethodDelete:
			deleted = append(deleted, strings.TrimPrefix(r.URL.Path, "/v1/objects/"))
			w.Write([]byte("{}"))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
		}
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	if err := deleteCmd(context.Background(), &out, c, []string{"runs", "-l", "workflow=q"}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(deleted, " ") != "Run/q-1 Run/q-2" || out.String() != "Run/q-1 deleted\nRun/q-2 deleted\n" {
		t.Fatalf("%v %q", deleted, out.String())
	}
	if err := deleteCmd(context.Background(), &out, c, []string{"-l", "workflow=q"}); err == nil {
		t.Fatal("delete -l without a kind")
	}
}
