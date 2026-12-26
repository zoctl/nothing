package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestObserverScope(t *testing.T) {
	credential, err := ObserverToken(tok, "on-call", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	h := Auth(tok, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Nothing-By") != "observer on-call" || r.Header.Get("Authorization") != "" {
			t.Error("handler got the wrong identity or a bearer token")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	check := func(method, target string, want int) {
		t.Helper()
		r := httptest.NewRequest(method, target, nil)
		r.Header.Set("Authorization", "Bearer "+credential)
		r.Header.Set("X-Nothing-By", "forged")
		r.Header.Set("X-Forwarded-Proto", "https")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || strings.Contains(w.Body.String(), credential) {
			t.Errorf("%s %s: status %d, want %d and no credential", method, target, w.Code, want)
		}
	}
	const base = "https://example.com"
	for _, path := range []string{"/v1/status", "/v1/metrics", "/v1/targets"} {
		check("GET", base+path, 204)
		check("GET", "http://example.com"+path, 401)
		for _, method := range []string{"HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
			check(method, base+path, 401)
		}
	}
	for _, path := range []string{
		"/v1/objects/Service", "/v1/objects/Secret/db?reveal=1", "/v1/instances/web/logs",
		"/v1/events", "/v1/watch?kinds=Secret", "/v1/top", "/v1/agent/top", "/v1/snapshot",
		"/v1/%73tatus", "/v1%2Fmetrics", "/v1/targets/", "/v1/status/../events",
		"/v1/metrics%2f..%2fobjects/Secret", "/v1//status", "/v1/targets?nodes=9100",
	} {
		check("GET", base+path, 401)
	}
	check("POST", base+"/v1/workflows/deploy/run", 401)
	check("POST", base+"/v1/apply", 401)
}

func TestObserverReadList(t *testing.T) {
	credential, err := ObserverToken(tok, "ops", time.Minute, "events")
	if err != nil {
		t.Fatal(err)
	}
	if ValidateBackup(credential, "", "", true) == nil || clusterKey(credential) {
		t.Fatal("accepted observer as agent key")
	}
	const endpoint = "https://example.com/v1/events"
	check := func(credential, method, target, body string, want int) {
		t.Helper()
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+credential)
		r.Header.Set("X-Forwarded-Proto", "https")
		w := httptest.NewRecorder()
		Auth(tok, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "" || r.Header.Get("X-Nothing-By") != "observer ops" {
				t.Fatal("wrong observer identity")
			}
			w.WriteHeader(204)
		})).ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("%s %s: got %d, want %d", method, target, w.Code, want)
		}
		if strings.Contains(w.Body.String(), credential) {
			t.Fatal("response contains bearer")
		}
	}
	check(credential, "GET", endpoint+"?since=10&object=Service%2Fweb", "", 204)
	check(credential, "GET", "http://example.com/v1/events", "", 401)
	check(credential, "GET", endpoint, "body", 401)
	check(credential, "POST", endpoint, "", 401)
	check(credential, "HEAD", endpoint, "", 401)
	for _, path := range []string{"status", "targets", "metrics", "objects/Secret/db", "events/", "%65vents", "events?", "events?reveal=1", "events?since=1&since=2", "events?since=%xx"} {
		check(credential, "GET", "https://example.com/v1/"+path, "", 401)
	}
	now := time.Now().Unix()
	base, _, _ := strings.Cut(credential, "~")
	check(base, "GET", "https://example.com/v1/status", "", 401)
	for _, bad := range []string{
		credential + "+metrics", signObserver(tok, "ops", now, now+60) + "~events",
		signNamed(tok, observerPrefix, "ops", "~events", now-60, now) + "~events",
		signNamed(tok, observerPrefix, "ops", "~events+logs", now, now+60) + "~events+logs",
	} {
		check(bad, "GET", endpoint, "", 401)
	}
}

func TestObserverCredential(t *testing.T) {
	now := time.Now().Unix()
	worker := workerPrefix + strings.Repeat("a", 64)
	valid := signObserver(tok, "ops", now, now+60)
	reject := func(key string, credentials ...string) {
		t.Helper()
		r := httptest.NewRequest("GET", "https://example.com/v1/status", nil)
		for _, v := range credentials {
			r.Header.Add("Authorization", "Bearer "+v)
		}
		w := httptest.NewRecorder()
		Auth(key, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Fatal("invalid credential reached handler")
		})).ServeHTTP(w, r)
		if w.Code != 401 {
			t.Errorf("invalid credential: %d", w.Code)
		}
	}
	reject(tok, valid, tok)
	reject(tok, tok, valid)
	reject(tok, worker)
	reject(worker, worker)
	reject("", worker)
	reject("other", valid)
	for _, key := range []string{"", worker, valid, ScrapeToken(tok), RunToken(tok, "deploy")} {
		reject(tok, signObserver(key, "ops", now, now+60))
	}
	for _, key := range []string{"", worker, valid} {
		reject(key, signObserver(key, "ops", now, now+60))
	}
	for _, bad := range []string{
		observerPrefix, valid + ".extra", valid[:len(valid)-1], strings.Replace(valid, ".ops.", ".dev.", 1),
		signObserver(tok, "bad name", now, now+60), signObserver(tok, "ops", now-60, now),
		signObserver(tok, "ops", now+60, now+120), signObserver(tok, "ops", now, now+3601),
	} {
		reject(tok, bad)
	}
}

func TestObserverLifetime(t *testing.T) {
	r := httptest.NewRequest("GET", "https://example.com/v1/status", nil)
	credential := signObserver(tok, "ops", 1000, 4600)
	for now, want := range map[int64]string{999: "", 1000: "ops", 4599: "ops", 4600: ""} {
		if observerName(r, tok, credential, now) != want {
			t.Errorf("wrong observer at %d", now)
		}
	}
	if observerName(r, tok, strings.Replace(credential, ".4600.", ".4590.", 1), 1000) != "" {
		t.Fatal("accepted edited expiry")
	}
}
