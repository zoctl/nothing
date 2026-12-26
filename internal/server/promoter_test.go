package server

import (
	"errors"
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
	if ValidateBackup(credential, "", true) == nil || clusterKey(credential) {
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
