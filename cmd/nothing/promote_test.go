package main

import (
	"bytes"
	"crypto/tls"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestRollbackPromoterCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	const key = "local-test-key"
	t.Setenv("NOTHING_TOKEN", key)
	var out bytes.Buffer
	for _, args := range []string{
		"mint -rollback secret/web/7/20/3 ops",
		"mint -rollback service/web/7/20/3 -version 0 ops",
		"mint -rollback= -route web -version 20 -weight 3 ops",
	} {
		if mintPromoter(t.Context(), &out, strings.Fields(args)) == nil || out.Len() != 0 {
			t.Fatal("accepted", args)
		}
	}
	if err := mintPromoter(t.Context(), &out, []string{"mint", "-rollback", "service/web/7/20/3", "ops"}); err != nil {
		t.Fatal(err)
	}
	cred := strings.TrimSuffix(out.String(), "\n")
	if !strings.HasPrefix(cred, server.PromoterPrefix) || strings.Contains(cred, key) {
		t.Fatal("expected only a rollback credential")
	}
	out.Reset()
	calls := 0
	h := server.Auth(key, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"ref":"Service/web","generation":5}`))
	}))
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		r.TLS = &tls.ConnectionState{}
		h.ServeHTTP(w, r)
	})}
	c := &api.Client{Token: cred, Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: tr}}
	args := strings.Fields("service web -uid 7 -version 20 -to 3")
	if rollback(t.Context(), &out, c, args) == nil || calls != 0 {
		t.Fatal("accepted mixed schemes")
	}
	c.Addrs = c.Addrs[:1]
	if rollback(t.Context(), &out, c, args[:2]) == nil || calls != 0 {
		t.Fatal("sent unpinned rollback")
	}
	if err := rollback(t.Context(), &out, c, args); err != nil || out.String() != "Service/web rolled back, now generation 5\n" || calls != 1 {
		t.Fatal("delegated rollback failed", err)
	}
}

func TestPromoterCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	const key = "local-test-key"
	t.Setenv("NOTHING_TOKEN", key)
	var out bytes.Buffer
	args := []string{"mint", "-route", "split", "-version", "41", "-weight", "25", "release"}
	if err := mintPromoter(t.Context(), &out, args); err != nil {
		t.Fatal(err)
	}
	cred := strings.TrimSuffix(out.String(), "\n")
	if !strings.HasPrefix(cred, server.PromoterPrefix) || strings.Contains(cred, key) {
		t.Fatal("expected only a promotion credential")
	}
	out.Reset()
	h := server.Auth(key, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Scheme == "https" {
			r.TLS = &tls.ConnectionState{}
		}
		h.ServeHTTP(w, r)
	})}
	c := &api.Client{Token: cred, Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: tr}}
	promoteArgs := []string{"split", "-version", "41", "-weight", "25"}
	if promote(t.Context(), &out, c, promoteArgs) == nil {
		t.Fatal("accepted mixed schemes")
	}
	c.Addrs = c.Addrs[:1]
	if err := promote(t.Context(), &out, c, promoteArgs); err != nil || out.String() != "Route/split promoted to 25%\n" {
		t.Fatal("delegated promotion failed", err)
	}
	out.Reset()
	for _, bad := range []string{"", cred} {
		t.Setenv("NOTHING_TOKEN", bad)
		if mintPromoter(t.Context(), &out, args) == nil || out.Len() != 0 {
			t.Fatal("minted from invalid credential")
		}
	}
}
