package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestObserverMint(t *testing.T) {
	// Minting uses the local token alone, without even a transport.
	c := &api.Client{Token: "local-test-key"}
	for _, test := range []struct {
		args []string
		ttl  int64
	}{
		{[]string{"mint", "ops"}, 900},
		{[]string{"mint", "-ttl", "1h", "ops"}, 3600},
	} {
		var out bytes.Buffer
		if err := observer(t.Context(), &out, c, test.args); err != nil {
			t.Fatal(err)
		}
		v := strings.TrimSuffix(out.String(), "\n")
		fields := strings.Split(v, ".")
		if len(fields) != 5 || strings.Contains(v, c.Token) {
			t.Fatal("expected just one observer credential")
		}
		issued, _ := strconv.ParseInt(fields[2], 10, 64)
		expires, _ := strconv.ParseInt(fields[3], 10, 64)
		if expires-issued != test.ttl {
			t.Error("wrong lifetime")
		}
		r := httptest.NewRequest("GET", "https://example.com/v1/status", nil)
		r.Header.Set("Authorization", "Bearer "+v)
		w := httptest.NewRecorder()
		server.Auth(c.Token, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Nothing-By") == "observer ops" {
				w.WriteHeader(204)
			}
		})).ServeHTTP(w, r)
		if w.Code != 204 {
			t.Fatal("server did not recognize minted identity")
		}
	}
}

func TestObserverMintRejects(t *testing.T) {
	const key = "private-test-key"
	check := func(token string, args ...string) {
		t.Helper()
		var out bytes.Buffer
		err := observer(t.Context(), &out, &api.Client{Token: token}, args)
		if err == nil || out.Len() != 0 || (token != "" && strings.Contains(err.Error(), token)) {
			t.Fatal("expected an error without credentials or output")
		}
	}
	for _, token := range []string{"", "worker-v1." + strings.Repeat("b", 64), server.CallbackToken(key, "ops"), "observer-v1.invalid"} {
		check(token, "mint", "ops")
	}
	check(key)
	check(key, "mint")
	check(key, "mint", "ops", "extra")
	check(key, "mint", "bad/"+key)
	check(key, "mint", strings.Repeat("a", 64))
	for _, ttl := range []string{"0", "-1m", "1.5s", "3601s", key} {
		check(key, "mint", "-ttl", ttl, "ops")
	}
}
