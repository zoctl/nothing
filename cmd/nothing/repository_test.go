package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const repoArgs = "-repository prod/2/5 "

func TestRepositoryOptions(t *testing.T) {
	id := strings.Repeat("a", 40)
	for _, bad := range []string{
		"", "-preview -approve " + id, "-reconcile -preview", "-approve " + id + " -reconcile",
		"-reconcile -resume", "-preview -resume", "-approve " + id + " -watch", "-reconcile -alerts -o json",
		"-preview -watch=false", "-preview=false -reconcile", "-preview -repo .", "-preview -set prod",
		"-preview -dir prod", "-preview -branch main -remote https://example.com/repo", "-preview -interval 1m",
		"-approve main", "-reconcile -repository prod/2/5", "-preview -o yaml",
	} {
		if _, _, err := parseSync(strings.Fields(repoArgs + bad)); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	for _, pin := range []string{"prod", "prod/2", "prod/2/1", "prod/1/02", "prod/0/1", "prod/1/x", "prod/1/2/3", "../1/2", "prod/1/18446744073709551616"} {
		if _, _, err := parseSync([]string{"-repository", pin, "-preview"}); err == nil {
			t.Errorf("accepted %q", pin)
		}
	}
}

func TestRepositoryPolicy(t *testing.T) {
	repo, git, write := manifestCheckout(t)
	write("env/prod/app.yaml", "kind: Config\nname: app\nlabels: {gitset: prod}\nspec: {data: {key: value}}\n")
	git("add", ".")
	git("commit", "-qm", "app")
	git("branch", "tracked")
	head := git("rev-parse", "HEAD")
	const remote = "https://example.com/repo.git"
	for _, tc := range []struct {
		policy, flags string
		ok, watch     bool
		writes        int
	}{
		{"report", "-preview -watch -o json -alerts", true, true, 0},
		{"report", "-approve " + head, false, false, 0},
		{"report", "-reconcile", false, false, 0},
		{"approval", "-approve " + head, true, false, 1},
		{"approval", "-reconcile", false, false, 0},
		{"sync", "-preview", true, false, 0},
		{"sync", "-approve " + strings.Repeat("f", 40), false, false, 0},
		{"sync", "-reconcile -watch", true, true, 1},
	} {
		t.Run(tc.policy+tc.flags, func(t *testing.T) {
			s, m, err := parseSync(strings.Fields(repoArgs + tc.flags))
			if err != nil {
				t.Fatal(err)
			}
			policy := spec.Repository{
				Meta: spec.Meta{Kind: spec.KindRepository, Name: "prod", UID: 2, Version: 5},
				Spec: spec.RepositorySpec{URL: remote, Branch: "tracked", Path: "env/prod", Interval: spec.Duration(time.Minute), Mode: tc.policy},
			}
			if tc.policy == "sync" {
				policy.Spec.ApprovedCommit = head
			}
			var dry, writes int
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == "GET" && r.URL.Path == "/v1/objects/Repository/prod":
					json.NewEncoder(w).Encode(policy.Object())
				case r.Method == "GET" && r.URL.Query().Get("selector") == "gitset=prod":
					fmt.Fprint(w, "[]")
				case r.Method == "POST" && r.URL.Path == "/v1/apply-checked":
					var a checkedApply
					if json.NewDecoder(r.Body).Decode(&a) != nil || a.Repository == nil || *a.Repository != (server.Match{UID: 2, Version: 5}) || a.GitSet != "prod" || a.GitCommit != head {
						t.Fatal("missing review pin")
					}
					if r.URL.Query().Get("dry") == "1" {
						dry++
					} else {
						writes++
					}
					fmt.Fprint(w, `[{"ref":"Config/app","action":"created"}]`)
				default:
					t.Fatalf("unexpected request: %v", r.URL)
				}
			})
			c := &api.Client{Token: "test", Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
			err = m.repository.load(t.Context(), c, &s, &m)
			if (err == nil) != tc.ok {
				t.Fatalf("load: %v", err)
			}
			if !tc.ok {
				return
			}
			if m.remote.url != remote || m.remote.branch != "tracked" || (m.interval == time.Minute) != tc.watch || (s.approve == head) != (tc.writes == 1) {
				t.Fatal("wrong source or approval")
			}
			// Use the local Git transport only after checking the resolved source.
			m.remote = &gitRemote{"file://" + repo, "tracked", "file"}
			var out strings.Builder
			if err := s.run(t.Context(), &out, c, m); err != nil || dry != 1 || writes != tc.writes {
				t.Fatalf("dry %d writes %d error %v", dry, writes, err)
			}
			policy.Version++
			if err := s.reconcile(t.Context(), &out, c, m); err == nil || !strings.Contains(err.Error(), "changed Repository") {
				t.Fatalf("stale policy: %v", err)
			}
			if m.alerts != nil && !strings.Contains(out.String(), `"alert":"failed"`) {
				t.Fatal(out.String())
			}
		})
	}
}
