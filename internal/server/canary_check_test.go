package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// Keep using the same read grant through heartbeat and status changes.
func checkPromotedCanary(t *testing.T, leader, follower *Server, r *spec.Route) func(bool) {
	t.Helper()
	pin := api.CanaryRevision{Name: r.Name, UID: r.UID, Generation: r.Generation}
	credential, err := ObserverToken(tok, "ci", time.Minute, pin.Read())
	if err != nil {
		t.Fatal(err)
	}
	const base = "https://example.com/v1/"
	other := pin
	other.UID++
	if rec := call(t, leader, "GET", base+other.Read(), tok, nil); rec.Code != 409 {
		t.Fatalf("wrong Route UID: %d", rec.Code)
	}
	if rec := call(t, follower, "GET", base+other.Read(), credential, nil); rec.Code != 401 {
		t.Fatalf("read grant crossed Route UID: %d", rec.Code)
	}
	check := func(confirmed bool) {
		t.Helper()
		want := api.CanaryResult{CanaryRevision: pin, Phase: "promoted", Weight: 100, Confirmed: confirmed}
		for _, s := range []*Server{leader, follower} {
			rec := call(t, s, "GET", base+pin.Read(), credential, nil)
			var got api.CanaryResult
			dec := json.NewDecoder(rec.Body)
			dec.DisallowUnknownFields()
			if rec.Code != 200 || rec.Header().Get("Cache-Control") != "no-store" || dec.Decode(&got) != nil || got != want {
				t.Fatalf("expected only canary result on %s, HTTP %d: got %+v, want %+v", s.cfg.ID, rec.Code, got, want)
			}
		}
	}
	check(true)
	return check
}

func TestCanaryObserverScope(t *testing.T) {
	const read = "canary/web/42/3"
	for _, reads := range [][]string{{read, "canary/other/42/3"}, {read, read}, {"canary/web/42"}, {"canary/web/42/03"}, {"canary/web/0/3"}, {"canary/web/42/0"}, {"canary/web/42/3/"}, {"canary/../42/3"}} {
		if _, err := ObserverToken(tok, "ci", time.Minute, reads...); err == nil {
			t.Errorf("minted invalid grant %v", reads)
		}
	}
	credential, err := ObserverToken(tok, "ci", time.Minute, read)
	if err != nil {
		t.Fatal(err)
	}
	const base = "https://example.com/v1/"
	s := &Server{cfg: Config{Token: tok, Scheme: "https", PlainFallback: true}}
	h := s.Authenticated(s.onLeader(func(http.ResponseWriter, *http.Request) { t.Fatal("dispatched read") }))
	check := func(method, target, token, body string, want int) {
		t.Helper()
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("%s %s: got %d, want %d", method, target, w.Code, want)
		}
	}
	check("GET", base+read, credential, "", 403) // no plain fallback
	check("GET", "http://example.com/v1/"+read, credential, "", 401)
	check("GET", base+read, credential, "body", 401)
	check("POST", base+read, credential, "", 401)
	check("GET", base+"canary/web/42/4", strings.Replace(credential, read, "canary/web/42/4", 1), "", 401)
	for _, path := range []string{read + "?", read + "?all=1", "canary/%77eb/42/3", "canary/web/42/4", "objects/Route/web", "objects/Node", "events", "upgrade/status"} {
		check("GET", base+path, credential, "", 401)
	}
}
