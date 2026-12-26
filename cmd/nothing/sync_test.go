package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func TestSyncOptions(t *testing.T) {
	id := strings.Repeat("a", 40)
	for _, tail := range []string{"", "--preview=false -approve " + id, "-preview -approve " + id, "-approve main", "-approve " + id + " -approve " + id, "-approve " + id + " -interval 1m -resume", "--preview -resume", "--preview -interval 9s", "--preview -interval 25h", "--preview -interval 0", "-preview -o yaml", "-approve " + id + " extra"} {
		if _, _, err := parseSync(strings.Fields("-dir prod -set prod " + tail)); err == nil {
			t.Errorf("accepted %q", tail)
		}
	}
	t.Setenv("NOTHING_CONFIG", write(t, "empty", "{}"))
	t.Setenv("NOTHING_ADDR", "https://good,http://bad")
	t.Setenv("NOTHING_TOKEN", "test")
	t.Setenv("NOTHING_CACERT", "")
	if err := dispatch(t.Context(), &strings.Builder{}, "sync", strings.Fields("-dir prod -set prod --preview")); err == nil || !strings.Contains(err.Error(), "HTTPS") {
		t.Fatalf("unsafe failover: %v", err)
	}
}

func TestSync(t *testing.T) {
	repo, git, write := manifestCheckout(t)
	write("prod/app.yaml", "kind: Config\nname: app\nlabels: {gitset: prod}\nspec: {data: {key: private-value}}\n")
	git("add", ".")
	git("commit", "-qm", "app")
	head := git("rev-parse", "HEAD")
	approve := "-approve " + head
	for _, tc := range []struct {
		name, flags, result string
		passes, writes      int
		fail                bool
	}{
		{"report", "--preview -interval 1m", "preview", 2, 0, false},
		{"remote", approve, "applied", 1, 1, false},
		{"remote moved", approve, "", 1, 0, true},
		{"unchanged", approve, "inSync", 1, 0, false},
		{"paused", approve, "blocked", 1, 0, true},
		{"resume", approve + " -resume", "applied", 1, 1, false},
		{"conflict", approve + " -interval 1m", "unconfirmed", 1, 1, true},
		{"timer", approve + " -interval 1m", "applied", 2, 1, false},
		{"other source", approve + " -interval 1m", "", 0, 0, true},
		{"moved", approve, "", 1, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{"-repo", repo, "-dir", "prod", "-set", "prod", "-o", "json"}, strings.Fields(tc.flags)...)
			src, mode, err := parseSync(args)
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(tc.name, "remote") {
				git("branch", "-f", "tracked", head)
				mode.remote = &gitRemote{"file://" + repo, "tracked", "file"}
			}
			if mode.interval != 0 {
				mode.interval = time.Millisecond
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			passes, writes := 0, 0
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					if r.URL.Path != "/v1/objects/Config" {
						fmt.Fprint(w, "[]")
						return
					}
					id := ""
					if tc.name == "other source" {
						id = strings.Repeat("f", 40)
					}
					fmt.Fprintf(w, `[{"kind":"Config","name":"app","labels":{"gitset":"prod"},"uid":1,"version":%d,"gitCommit":%q}]`, passes+1, id)
					return
				}
				dry := r.URL.Query().Get("dry") == "1"
				var req checkedApply
				if r.Method != "POST" || r.URL.Path != "/v1/apply-checked" || json.NewDecoder(r.Body).Decode(&req) != nil || req.GitCommit != head || req.GitResume != (tc.name == "resume" && !dry) {
					t.Fatal("invalid sync request")
				}
				if dry {
					passes++
				} else {
					writes++
				}
				if passes > tc.passes || writes > tc.writes || req.Expect["Config/app"] != (server.Match{UID: 1, Version: uint64(passes)}) {
					t.Fatal("unexpected request or stale comparison")
				}
				if tc.name == "moved" {
					git("commit", "--allow-empty", "-qm", "new HEAD")
				}
				if tc.name == "remote moved" && dry {
					git("branch", "-f", "tracked", git("commit-tree", "HEAD^{tree}", "-p", "HEAD", "-m", "new tip"))
				}
				if tc.name == "conflict" && !dry {
					http.Error(w, "private-value", 409)
					return
				}
				res := server.ApplyResult{Ref: "Config/app", Action: "changed", GitHold: tc.name == "paused" || tc.name == "resume"}
				if tc.name == "unchanged" || tc.name == "timer" && passes == 2 {
					res.Action = "unchanged"
				}
				if tc.name == "report" {
					res.SourceOnly = true
				}
				if passes == 2 {
					cancel()
				}
				json.NewEncoder(w).Encode([]server.ApplyResult{res})
			})
			c := &api.Client{Token: "test", Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
			var out strings.Builder
			err = src.reconcile(ctx, &out, c, mode)
			if (err != nil) != tc.fail || passes != tc.passes || writes != tc.writes || strings.Contains(out.String()+fmt.Sprint(err), "private-value") {
				t.Fatalf("passes %d writes %d error %v", passes, writes, err)
			}
			if tc.result == "" {
				if out.Len() != 0 {
					t.Fatal("unexpected report")
				}
				return
			}
			dec := json.NewDecoder(strings.NewReader(out.String()))
			for i := 0; i < passes; i++ {
				var report gitReport
				want := tc.result
				if i == 1 && tc.name == "timer" {
					want = "inSync"
				}
				if dec.Decode(&report) != nil || report.Commit != head || report.Result != want || (tc.name == "report" && len(report.Source) != 1) || (tc.name == "paused" && len(report.Held) != 1) {
					t.Fatal(report)
				}
			}
		})
	}
}
