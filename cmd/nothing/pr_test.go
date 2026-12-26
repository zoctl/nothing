package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestDraftPR(t *testing.T) {
	const token = "github_pat_fixture"
	for _, k := range []string{"NOTHING_TOKEN", "NOTHING_RUN_TOKEN", "NOTHING_PREVIEW_TOKEN", "NOTHING_HOOK_SECRET", "NOTHING_GITHUB_STATUS_TOKEN", "NOTHING_GITHUB_PR_TOKEN"} {
		t.Setenv(k, "")
	}
	base, head, changed := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	repo := "org/deploy"
	topic := "work/deploy"
	args := []string{"-repo", repo, "-base", "main", "-at", base, "-head", topic}
	gotHead := head
	calls, writes := 0, 0
	redirect := false
	transport := handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Scheme != "https" || r.URL.Host != "api.github.com" || r.Header.Get("Authorization") != "Bearer "+token {
			t.Fatal("wrong destination or credential")
		}
		if redirect {
			w.Header().Set("Location", "https://api.github.com/other")
			http.Error(w, "private", 307)
			return
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /repos/org/deploy/git/ref/heads/main", "GET /repos/org/deploy/git/ref/heads/work/deploy":
			name := strings.TrimPrefix(r.URL.Path, "/repos/org/deploy/git/ref/heads/")
			id := base
			if name == topic {
				id = head
			}
			fmt.Fprintf(w, `{"ref":"refs/heads/%s","object":{"type":"commit","sha":%q}}`, name, id)
		case "POST /repos/org/deploy/pulls":
			writes++
			b, _ := io.ReadAll(r.Body)
			if string(b) != `{"base":"main","head":"work/deploy","title":"Review work/deploy","draft":true}` {
				t.Fatal("unexpected PR body")
			}
			w.WriteHeader(201)
			fmt.Fprintf(w, `{"number":12,"draft":true,"state":"open","base":{"ref":"main","sha":%q,"repo":{"full_name":"org/deploy"}},"head":{"ref":"work/deploy","sha":%q,"repo":{"full_name":"org/deploy"}}}`, base, gotHead)
		default:
			t.Fatal("unexpected request")
		}
	})}
	var out strings.Builder
	run := func(a []string, ok bool) {
		t.Helper()
		out.Reset()
		err := prCmd(t.Context(), &out, a, transport)
		if (err == nil) != ok || strings.Contains(out.String()+fmt.Sprint(err), token) || strings.Contains(out.String()+fmt.Sprint(err), "private") {
			t.Fatal("unexpected result or leaked data")
		}
	}
	run(args, false)
	t.Setenv("NOTHING_GITHUB_PR_TOKEN", token)
	for _, v := range []string{"../other", "fork:topic", "main", "HEAD", "a#b"} {
		run(append(args[:7:7], v), false)
	}
	for _, key := range []string{"NOTHING_TOKEN", "NOTHING_PREVIEW_TOKEN"} {
		t.Setenv(key, "other")
		run(args, false)
		t.Setenv(key, "")
	}
	if calls != 0 {
		t.Fatal("called before validation")
	}
	run(args, true)
	var p prPlan
	if json.Unmarshal([]byte(out.String()), &p) != nil || len(p.Approval) != 64 || p.HeadSHA != head || !p.Request.Draft || calls != 2 || writes != 0 {
		t.Fatal("bad preview")
	}
	approved := append(args, "-approve", p.Approval)
	head = changed
	run(approved, false)
	head = gotHead
	base = changed
	run(approved, false)
	base = args[5]
	if writes != 0 {
		t.Fatal("stale approval")
	}
	run(approved, true)
	if out.String() != "https://github.com/org/deploy/pull/12\n" || writes != 1 {
		t.Fatal("bad confirmation")
	}
	gotHead = changed
	run(approved, false)
	if writes != 2 {
		t.Fatal("did not check concurrent push")
	}
	redirect = true
	calls = 0
	run(args, false)
	if calls != 1 {
		t.Fatal("followed redirect")
	}
}
