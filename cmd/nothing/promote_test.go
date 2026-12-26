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
