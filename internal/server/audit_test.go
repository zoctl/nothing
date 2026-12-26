package server

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/store"
)

func TestAuditAPI(t *testing.T) {
	ss, _ := testServers(t, 3, "https", Config{Audit: true})
	s, f := leader(t, ss)
	const path = "https://example.com/v1/audit"
	read := func(s *Server, query string) store.AuditPage {
		t.Helper()
		rec := call(t, s, "GET", path+query, tok, nil)
		var page store.AuditPage
		if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(rec.Body.Bytes(), &page) != nil || rec.Header().Get("X-Nothing-Index") != strconv.FormatUint(page.Index, 10) {
			t.Fatalf("invalid page, HTTP %d", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "private") {
			t.Fatal("request data in audit response")
		}
		return page
	}
	first := read(s, "")
	if len(first.Records) == 0 || first.Records[0].Action != "leaderElected" || first.Records[0].MemberID != memberID(s.cfg.ID) {
		t.Fatal("missing leader election")
	}
	if got, _ := s.store.ClusterEvents(); len(got) != 0 {
		t.Fatal("audit exposed election to events observers")
	}
	r := httptest.NewRequest("POST", "https://example.com/v1/apply", strings.NewReader("kind: Secret\nname: db\nspec: {data: {password: private}}\n"))
	r.Header.Set("Authorization", "Bearer "+tok)
	r.Header.Set("X-Nothing-By", "promoter forged")
	w := httptest.NewRecorder()
	f.Authenticated(f.Handler()).ServeHTTP(w, r)
	results(t, w)
	if _, err := s.kvWrite(t.Context(), &store.KVOp{Grant: &store.Lease{ID: 123, TTL: 200}}); err != nil {
		t.Fatal(err)
	}
	page := read(f, fmt.Sprintf("?since=%d", first.Index))
	if len(page.Records) != 2 || page.Records[0].Object != "Secret/db" || page.Records[0].Actor != "admin" || page.Records[1].Actor != "kv" {
		t.Fatal("wrong actor or cursor")
	}
	if got := read(s, fmt.Sprintf("?since=%d", page.Index)); len(got.Records) != 0 || page.Index != got.Index {
		t.Fatal("read generated an audit record")
	}
	observer, err := ObserverToken(tok, "reader", time.Minute, "events")
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"", observer, RunToken(tok, "build"), ScrapeToken(tok)} {
		if rec := call(t, f, "GET", path, token, nil); rec.Code != 401 {
			t.Fatal("read without admin", rec.Code)
		}
	}
	for query, want := range map[string]int{"?since=": 400, "?since=-1": 400, "?since=1&since=2": 400, "?unknown=1": 400, "?since=18446744073709551615": 503} {
		if rec := call(t, s, "GET", path+query, tok, nil); rec.Code != want {
			t.Fatal(query, rec.Code)
		}
	}
	// Model a write from a server with auditing off, including log replay.
	if _, err := s.raft.Apply(t.Context(), store.Encode(&store.Batch{})); err != nil {
		t.Fatal(err)
	}
	if rec := call(t, f, "GET", path+"?since=0", tok, nil); rec.Code != 410 {
		t.Fatal("missing gap response", rec.Code)
	}
	gap := read(s, "")
	if gap.UnavailableThrough <= page.Index {
		t.Fatal("missing watermark")
	}
	read(s, fmt.Sprintf("?since=%d", gap.UnavailableThrough))
}

func TestAuditWorkflow(t *testing.T) {
	ss, _ := testServers(t, 1, "https", Config{Audit: true})
	s, _ := leader(t, ss)
	wf := "kind: Workflow\nname: build\nspec: {concurrency: queue, jobs: {build: {run: {exec: echo}}}}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, wf))
	o := s.store.Get("Workflow", "build")
	resource := fmt.Sprintf("workflow/build/%d/%d", o.UID, o.Version)
	credential, err := WorkflowStartToken(tok, "reviewer", resource, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	one := started(t, call(t, s, "POST", "https://example.com"+workflowStartTarget(resource), credential, nil))
	two := started(t, call(t, s, "POST", "/v1/workflows/build/run", RunToken(tok, "build"), nil))
	actors := map[string]string{}
	for _, e := range s.store.Audit().Records {
		if e.Action == "create" {
			actors[e.Object] = e.Actor
		}
	}
	if actors["Run/"+one.Run] != "promoter/reviewer" || actors["Run/"+two.Run] != "run/build" {
		t.Fatal("lost workflow identity", actors)
	}
}

func TestAuditOff(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, svc))
	if rec := call(t, s, "GET", "/v1/audit", tok, nil); rec.Code != 409 || s.store.Audit() != nil {
		t.Fatal("unexpected audit on default configuration")
	}
}
