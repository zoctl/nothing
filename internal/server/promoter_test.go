package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/store"
)

func TestPromoterScope(t *testing.T) {
	const base = "https://example.com"
	const path = "/v1/routes/web/promote/41/25"
	credential, err := PromoterToken(tok, "reviewer", "web", 41, 25, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	h := Auth(tok, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g, ok := r.Context().Value(promotionKey{}).(promotionGrant)
		if !ok || g.name != "reviewer" || r.Header.Get("X-Nothing-By") != "promoter reviewer" || w.Header().Get("Cache-Control") != "no-store" {
			t.Error("wrong promotion grant")
		}
		w.WriteHeader(204)
	}))
	check := func(method, url, body string, want int, credentials ...string) {
		t.Helper()
		r := httptest.NewRequest(method, url, strings.NewReader(body))
		r.Header.Set("X-Nothing-By", "forged")
		r.Header.Set("X-Forwarded-Proto", "https")
		for _, c := range credentials {
			r.Header.Add("Authorization", "Bearer "+c)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || strings.Contains(w.Body.String(), credential) {
			t.Fatalf("%s %s: got %d, want %d without credential", method, url, w.Code, want)
		}
	}
	check("POST", base+path, "", 204, credential)
	check("GET", base+path, "", 401, credential)
	check("POST", "http://example.com"+path, "", 401, credential)
	check("POST", base+path, "data", 401, credential)
	check("POST", base+path, "", 401, tok, credential)
	for _, p := range []string{
		path + "?", path + "?dry=1", path + "/", "/v1/routes/%77eb/promote/41/25",
		"/v1/routes/web/promote/041/25", "/v1/routes/other/promote/41/25",
		"/v1/routes/web/promote/41/100", "/v1/routes/web/promote/42/25",
		"/v1/apply", "/v1/objects/Secret/key?reveal=1", "/v1/workflows/web/run", "/v1/snapshot",
	} {
		check("POST", base+p, "", 401, credential)
	}
	now := time.Now().Unix()
	for _, bad := range []string{
		credential + ".", strings.Replace(credential, "reviewer", "other", 1),
		signNamed(tok, PromoterPrefix, "reviewer", path, now-60, now),
		signNamed(tok, PromoterPrefix, "reviewer", path, now+60, now+90),
		signNamed(tok, PromoterPrefix, "reviewer", path, now, now+901),
		signNamed(ScrapeToken(tok), PromoterPrefix, "reviewer", path, now, now+60),
	} {
		check("POST", base+path, "", 401, bad)
	}
	if ValidateBackup(credential, "", "", true) == nil || clusterKey(credential) {
		t.Fatal("accepted promoter as cluster credential")
	}
	for _, ttl := range []time.Duration{0, time.Millisecond, 1500 * time.Millisecond, 16 * time.Minute} {
		if _, err := PromoterToken(tok, "reviewer", "web", 41, 25, ttl); err == nil {
			t.Fatal("accepted ttl", ttl)
		}
	}
	for _, bad := range []string{"route/web", "route/../41/25", "route/web/0/25", "route/web/41/0", "route/web/41/101", "route/web/41/+5", "route/web/41/05", "route/web/041/5"} {
		if _, err := AccessPath("promote", bad); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}

func TestRollbackScope(t *testing.T) {
	for _, scope := range []string{"service/web", "secret/web/7/20/3", "config/web/7/20/3", "service/../7/20/3",
		"route/web/07/20/3", "service/web/0/20/3", "service/web/7/0/3", "service/web/7/20/0", "service/web/7/20/3/"} {
		if _, err := RollbackToken(tok, "ops", scope, time.Minute); err == nil {
			t.Fatal("minted", scope)
		}
		if _, err := AccessPath("rollback", scope); err == nil {
			t.Fatal("accepted", scope)
		}
	}
	credential, err := RollbackToken(tok, "ops", "service/web/7/20/3", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	const path = "/v1/objects/Service/web/restore/7/20/3"
	const base = "https://example.com"
	h := Auth(tok, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	check := func(method, url, body string, want int) {
		t.Helper()
		r := httptest.NewRequest(method, url, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+credential)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: got %d, want %d", method, url, w.Code, want)
		}
	}
	check("POST", base+path, "", 204)
	check("GET", base+path, "", 401)
	check("POST", "http://example.com"+path, "", 401)
	check("POST", base+path, "{}", 401)
	for _, p := range []string{path + "?", path + "?generation=3", "/v1/objects/Service/%77eb/restore/7/20/3",
		"/v1/objects/Route/web/restore/7/20/3", "/v1/objects/Service/other/restore/7/20/3",
		"/v1/objects/Service/web/restore/8/20/3", "/v1/objects/Service/web/restore/7/21/3", "/v1/objects/Service/web/restore/7/20/2",
		"/v1/objects/Service/web/rollback", "/v1/objects/Service/web/rollback/7/4", "/v1/routes/web/promote/20/3"} {
		check("POST", base+p, "", 401)
	}
	b := new(store.Batch)
	promotionGrant{"ops", time.Now().Unix()}.bind(b)
	if b.BeforeAppend() != store.ErrConflict {
		t.Fatal("expired rollback allowed at append")
	}
}

func TestDelegatedWorkflowStart(t *testing.T) {
	ss, _ := clusterWithScheme(t, 3, "https")
	s, follower := leader(t, ss)
	const wf = "kind: Workflow\nname: build\nspec:\n  concurrency: allow\n  inputs: {ref: main}\n  jobs:\n    test: {run: {exec: test}}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, wf))
	o := s.Store().Get("Workflow", "build")
	scope := fmt.Sprintf("workflow/build/%d/%d", o.UID, o.Version)
	credential, err := WorkflowStartToken(tok, "builder", scope, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	const base = "https://example.com/v1/workflows/build/run"
	path := fmt.Sprintf("%s/%d/%d", base, o.UID, o.Version)
	for _, target := range []string{base, path + "?input.ref=other", path + "?", strings.Replace(path, "https:", "http:", 1), path + "0", "https://example.com/v1/runs/build-1/cancel"} {
		if r := call(t, s, "POST", target, credential, nil); r.Code != 401 {
			t.Fatal(target, r.Code)
		}
	}
	if r := call(t, s, "POST", path, credential, `{"priority":10}`); r.Code != 401 {
		t.Fatal("accepted body", r.Code)
	}
	if r := call(t, s, "POST", fmt.Sprintf("%s/%d/%d", base, o.UID+1, o.Version), tok, nil); r.Code != 409 {
		t.Fatal("wrong UID", r.Code)
	}
	// Model a request authenticated while valid but delayed past expiry.
	ctx := context.WithValue(t.Context(), promotionKey{}, promotionGrant{"builder", time.Now().Unix()})
	expired := httptest.NewRequestWithContext(ctx, "POST", path, nil)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, expired)
	if rec.Code != 409 || s.Store().Get("Workflow", "build").Version != o.Version {
		t.Fatal("expired grant reached Raft", rec.Code)
	}
	// Have a competing start win between planning and append. The loser
	// must recheck the reviewed version even though concurrency allows both.
	var first RunStarted
	s.beforeWrite = func() {
		s.beforeWrite = nil
		first = started(t, call(t, follower, "POST", path, credential, nil))
	}
	for range 2 {
		if r := call(t, s, "POST", path, credential, nil); r.Code != 409 {
			t.Fatal("replay", r.Code)
		}
	}
	r := getRun(t, s, first.Run)
	if r.Spec.By != "promoter builder" || r.Spec.Inputs["ref"] != "main" || r.Spec.Priority != 0 || r.Spec.Key != "" {
		t.Fatal("wrong actor or start parameters")
	}
	runs, _ := s.Store().List("Run", nil)
	if len(runs) != 1 {
		t.Fatal("runs", len(runs))
	}
	events, _ := s.Store().ClusterEvents()
	count := 0
	for _, e := range events {
		if e.Object == r.Ref() && e.Type == "created" && e.Approver == "builder" {
			count++
		} else if e.Approver != "" {
			t.Fatal("unexpected approver", e)
		}
	}
	if count != 1 {
		t.Fatal("delegated starts", count)
	}
}

func TestCheckedStartNoReplace(t *testing.T) {
	ss, _ := clusterWithScheme(t, 1, "https")
	s, _ := leader(t, ss)
	const wf = "kind: Workflow\nname: build\nspec:\n  concurrency: replace\n  jobs:\n    test: {run: {exec: test}}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, wf))
	first := started(t, call(t, s, "POST", "/v1/workflows/build/run", tok, nil))
	o := s.Store().Get("Workflow", "build")
	path := fmt.Sprintf("https://example.com/v1/workflows/build/run/%d/%d", o.UID, o.Version)
	r := call(t, s, "POST", path, tok, nil)
	if r.Code != 409 || !strings.Contains(r.Body.String(), "cannot change another Run") || getRun(t, s, first.Run).Spec.Cancel {
		t.Fatal("checked replace", r.Code, r.Body)
	}
}

func TestDelegatedRollback(t *testing.T) {
	ss, _ := clusterWithScheme(t, 3, "https")
	s, follower := leader(t, ss)
	for _, host := range []string{"old", "new"} {
		doc := "kind: Route\nname: web\nspec: {host: " + host + ".example.com, service: s, port: http}"
		results(t, call(t, s, "POST", "/v1/apply", tok, doc))
	}
	o := s.Store().Get("Route", "web")
	scope := fmt.Sprintf("route/web/%d/%d/1", o.UID, o.Version)
	credential, err := RollbackToken(tok, "ops", scope, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("https://example.com/v1/objects/Route/web/restore/%d/%d/1", o.UID, o.Version)
	if r := call(t, follower, "POST", path, credential, nil); r.Code != 200 {
		t.Fatal("forwarded rollback", r.Code)
	}
	if r := call(t, s, "POST", path, credential, nil); r.Code != 409 {
		t.Fatal("replay", r.Code)
	}
	got := s.Store().Get("Route", "web")
	if got.Generation != 3 || string(got.Spec) != string(o.History[0].Spec) {
		t.Fatal("wrong restored spec")
	}
	events, _ := s.Store().ClusterEvents()
	count := 0
	for _, e := range events {
		if e.Type == "manualRollback" && e.Object == "Route/web" && e.Generation == 3 && e.Approver == "ops" {
			count++
		} else if e.Approver != "" {
			t.Fatal("unexpected approver", e)
		}
	}
	if count != 1 {
		t.Fatal("rollback events", count)
	}
}

func TestPromoterNoPlainFallback(t *testing.T) {
	credential, err := PromoterToken(tok, "release", "web", 41, 25, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{cfg: Config{Token: tok, Scheme: "https", PlainFallback: true}}
	h := s.Authenticated(s.onLeader(func(http.ResponseWriter, *http.Request) { t.Fatal("reached promotion") }))
	check := func(method, path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "https://example.com"+path, nil)
		r.Header.Set("Authorization", "Bearer "+credential)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if w := check("POST", "/v1/routes/web/promote/41/25"); w.Code != http.StatusForbidden {
		t.Fatal(w.Code)
	}
	path, err := AccessPath("promote", "route/web/41/25")
	if err != nil {
		t.Fatal(err)
	}
	if w := check("GET", path); w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"allowed":false}` {
		t.Fatal("offered promotion during migration")
	}
}

func TestPromoterAppend(t *testing.T) {
	stale := errors.New("stale health")
	now := time.Now().Unix()
	for _, tc := range []struct {
		expires     int64
		check, want error
	}{{now + 60, nil, nil}, {now + 60, stale, stale}, {now, nil, store.ErrConflict}} {
		b := &store.Batch{BeforeAppend: func() error { return tc.check }}
		promotionGrant{"release", tc.expires}.bind(b)
		if b.Approver != "release" || b.BeforeAppend() != tc.want {
			t.Fatal("lost append guard or identity")
		}
	}
}
