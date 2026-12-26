package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestSecretCheck(t *testing.T) {
	const arg = "db/9007199254740993"
	pin := api.SecretRevision{Name: "db", Version: 9007199254740993}
	c := &api.Client{Addrs: []string{"https://example.com"}, Token: "observer-v1.test"}
	var body string
	calls := 0
	c.HTTP = &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.RequestURI() != "/v1/rotation/"+arg || r.Header.Get("Authorization") != "Bearer "+c.Token {
			t.Fatal("unexpected rotation request")
		}
		if body == "" {
			http.Error(w, "private details", 409)
			return
		}
		fmt.Fprint(w, body)
	})}}
	var out bytes.Buffer
	run := func(args ...string) error { out.Reset(); return secretCheck(t.Context(), &out, c, args) }
	for _, args := range [][]string{{}, {"db"}, {"-o", "yaml", arg}, {arg, "extra"}, {"db/01"}, {"db/0"}, {"db/1?reveal=1"}, {"db/18446744073709551616"}} {
		if run(args...) == nil {
			t.Fatal("accepted invalid check", args)
		}
	}
	c.Addrs = append(c.Addrs, "http://example.com")
	if run(arg) == nil || calls != 0 {
		t.Fatal("sent invalid request or allowed plain fallback")
	}
	c.Addrs = c.Addrs[:1]
	for _, bad := range []string{"", `{"name":"db","version":"9007199254740993","current":2}`, `{"name":"private","version":"9007199254740993","current":2,"earlier":0,"unknown":0,"files":0}`, `{"name":"db","version":"9007199254740992","current":2,"earlier":0,"unknown":0,"files":0}`} {
		body = bad
		if err := run(arg); err == nil || strings.Contains(err.Error(), "private") || out.Len() != 0 {
			t.Fatal("accepted or printed invalid report")
		}
	}
	for _, tc := range []struct {
		current, earlier, unknown, files int
		ok                               bool
	}{{0, 0, 0, 0, false}, {1, 1, 0, 0, false}, {1, 0, 1, 0, false}, {1, 0, 0, 1, false}, {2, 0, 0, 0, true}} {
		want := api.RotationResult{SecretRevision: pin, Current: tc.current, Earlier: tc.earlier, Unknown: tc.unknown, Files: tc.files}
		b, _ := json.Marshal(want)
		body = string(b)
		var got api.RotationResult
		if err := run("-o", "json", arg); (err == nil) != tc.ok || json.Unmarshal(out.Bytes(), &got) != nil || got != want {
			t.Fatal("unexpected counts or exit", got, err)
		}
	}
	if run(arg) != nil || !strings.Contains(out.String(), "version=9007199254740993 current=2 earlier=0 unknown=0 files=0") {
		t.Fatal("missing text report")
	}
	t.Setenv("NOTHING_TOKEN", "")
	if err := dispatch(t.Context(), &out, "secret", []string{"check", arg}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatal("accepted empty credential override")
	}
}
