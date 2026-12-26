package main

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestCanI(t *testing.T) {
	const token = "private-test"
	path, err := server.AccessPath("deploy", "service/web")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		code      int
		body, out string
	}{
		{200, `{"allowed":true}`, "yes\n"}, {200, `{"allowed":false}`, "no\n"},
		{200, "{}", ""}, {200, `{"allowed":null}`, ""}, {200, `{"allowed":true}bad`, ""},
		{200, `{"allowed":false,"allowed":true}`, ""}, {200, `{"allowed":true,"error":"private-data"}`, ""},
		{200, `{"allowed":true}` + strings.Repeat(" ", 256), ""},
		{307, "private-redirect", ""}, {404, "private-missing", ""}, {401, "private-unauthorized", ""},
	} {
		calls := 0
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			if calls > 2 || r.Method != "GET" || r.URL.Scheme != "https" || r.URL.RequestURI() != "/v1/auth/can-i?action=deploy&resource=service%2Fweb" || r.Body != nil || r.Header.Get("Authorization") != "Bearer "+token {
				t.Fatal("unexpected request")
			}
			if r.Host == "first" {
				w.WriteHeader(503)
				return
			}
			w.Header().Set("Location", "/v1/apply")
			w.WriteHeader(tc.code)
			w.Write([]byte(tc.body))
		})
		c := &api.Client{Addrs: []string{"https://first", "https://second/"}, Token: token, HTTP: &http.Client{Transport: handlerTransport{h}}}
		var out bytes.Buffer
		err := canI(t.Context(), &out, c, path)
		if calls != 2 || out.String() != tc.out || (err == nil) != (tc.out == "yes\n") || err != nil && strings.Contains(err.Error(), "private-") {
			t.Fatalf("wrong decision or unsafe output for HTTP %d", tc.code)
		}
	}
}

func TestCanIRefusals(t *testing.T) {
	tr := handlerTransport{http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("sent credential") })}
	for _, bad := range []string{"http://other", "https://user@other", "https://other/path", "https://other?x=y", "https://other#fragment"} {
		c := &api.Client{Token: "private-test", Addrs: []string{"https://good", bad}, HTTP: &http.Client{Transport: tr}}
		if canI(t.Context(), &bytes.Buffer{}, c, "/v1/auth/can-i") == nil {
			t.Fatal("accepted unsafe failover")
		}
	}
	t.Setenv("NOTHING_ADDR", "http://example.com")
	t.Setenv("NOTHING_CONFIG", write(t, "empty", "{}"))
	t.Setenv("NOTHING_TOKEN", "private-test")
	t.Setenv("NOTHING_CACERT", write(t, "ca", "invalid"))
	for _, args := range [][]string{nil, {"can-i", "deploy"}, {"can-i", "deploy", "service/web", "more"}, {"can-i", "run", "workflow/../other"}, {"can-i", "deploy", "service/web"}} {
		var out bytes.Buffer
		err := dispatch(t.Context(), &out, "auth", args)
		if err == nil || out.Len() != 0 || strings.Contains(err.Error(), "private-") || strings.Contains(err.Error(), "CA") != (len(args) == 3 && args[1] == "deploy") {
			t.Fatal("missing validation or unsafe error")
		}
	}
	t.Setenv("NOTHING_TOKEN", "")
	t.Setenv("NOTHING_CONFIG", write(t, "local", "token: private-test\n"))
	if err := authCmd(t.Context(), &bytes.Buffer{}, []string{"can-i", "get", "status"}); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatal("empty override fell back to agent configuration")
	}
}
