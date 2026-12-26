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

func TestWorkflowStartPromoterCLI(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", t.TempDir()+"/missing")
	t.Setenv("NOTHING_CACERT", "")
	const key = "local-test-key"
	t.Setenv("NOTHING_TOKEN", key)
	var out bytes.Buffer
	for _, scope := range []string{"workflow/build/7/20 -route web", "workflow/build/7/20 -rollback=", "workflow/build/7", "workflow/build/0/20", "workflow/build/7/020", "workflow/../7/20"} {
		if mintPromoter(t.Context(), &out, strings.Fields("mint -run "+scope+" ops")) == nil || out.Len() != 0 {
			t.Fatal("accepted", scope)
		}
	}
	if err := mintPromoter(t.Context(), &out, strings.Fields("mint -run workflow/build/7/20 ops")); err != nil {
		t.Fatal(err)
	}
	cred := strings.TrimSpace(out.String())
	out.Reset()
	calls := 0
	h := server.Auth(key, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/workflows/build/run/7/20" || r.Header.Get("X-Nothing-By") != "promoter ops" {
			t.Fatal("wrong start or actor")
		}
		if r.URL.Host == "old" {
			w.WriteHeader(404)
			return
		}
		w.Write([]byte(`{"run":"build-1"}`))
	}))
	tr := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		r.TLS = &tls.ConnectionState{}
		h.ServeHTTP(w, r)
	})}
	c := &api.Client{Token: cred, Addrs: []string{"https://cluster", "http://other"}, HTTP: &http.Client{Transport: tr}}
	const args = "build -uid 7 -version 20"
	run := func(args string) error { return runCmd(t.Context(), &out, c, strings.Fields(args)) }
	if run(args) == nil || calls != 0 {
		t.Fatal("accepted mixed schemes")
	}
	c.Addrs = []string{"https://old"}
	for _, bad := range []string{"build", "build -uid 7", "build -version 20", args + " -i ref=other", args + " -p 0", args + " -k key", args + " -f"} {
		if run(bad) == nil || calls != 0 {
			t.Fatal("sent", bad)
		}
	}
	if err := run(args); !api.IsNotFound(err) || calls != 1 || out.Len() != 0 {
		t.Fatal("expected 404 without fallback", err, calls)
	}
	c.Addrs = []string{"https://cluster"}
	if err := run(args); err != nil || calls != 2 || out.String() != "Run/build-1 created\n" {
		t.Fatal("delegated start failed", err, calls)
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
