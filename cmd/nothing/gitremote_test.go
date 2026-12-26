package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestSyncRemote(t *testing.T) {
	args := "-dir prod -set prod -preview -o json -alerts -remote "
	for _, remote := range []string{"https://example.com/infra.git", "ssh://git@example.com:443/test/infra.git"} {
		_, mode, err := parseSync(strings.Fields(args + remote + " -branch prod/release"))
		if err != nil || mode.remote == nil || mode.alerts == nil {
			t.Fatal(err)
		}
	}
	for _, remote := range []string{"/repo", "file:///repo", "http://example.com/infra", "https://user@example.com/repo", "ssh://git:pass@example.com/app", "https://example.com/app?key", "ssh://-a/infra.git", "https://example.com/a/../repo", "https://example.com/repo -repo .", "https://example.com/app -o text"} {
		if _, _, err := parseSync(strings.Fields(args + remote + " -branch prod")); err == nil {
			t.Error("accepted", remote)
		}
	}
	for _, branch := range []string{"", "refs/tags/v1", "main^", "test.lock", "HEAD", "main..stable", "-f"} {
		if parseGitRemote("https://example.com/test.git", branch) != nil {
			t.Error(branch)
		}
	}
	repo, git, write := manifestCheckout(t)
	write("prod/app.yaml", "kind: Config\nname: app\nlabels: {gitset: prod}\nspec: {data: {key: value}}\n")
	git("add", ".")
	git("commit", "-qm", "test")
	git("branch", "prod")
	git("tag", "tagonly")
	id := git("rev-parse", "HEAD")
	git("commit", "--allow-empty", "-qm", "different HEAD")
	r := gitRemote{"file://" + repo, "prod", "file"}
	dir, cleanup, err := r.snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	commit, objs, err := gitManifests(t.Context(), dir, "prod")
	if err != nil || len(objs) != 1 || commit != id || !r.confirm(t.Context(), dir, id) {
		t.Fatal(commit, err)
	}
	if _, err := os.Stat(dir + "/prod"); !os.IsNotExist(err) {
		t.Fatal("checked out worktree files")
	}
	git("branch", "-f", "prod", "HEAD")
	if r.confirm(t.Context(), dir, id) {
		t.Fatal("accepted stale commit")
	}
	r.branch = "tagonly"
	if _, cleanup, err := r.snapshot(t.Context()); err == nil {
		cleanup()
		t.Fatal("accepted tag")
	}
}

func TestSyncAlerts(t *testing.T) {
	mode := gitMode{json: true, alerts: &gitAlerts{}}
	for _, tc := range []struct{ result, alert string }{{"inSync", ""}, {"preview", "drift"}, {"preview", ""}, {"inSync", "resolved"}, {"inSync", ""}, {"blocked", "blocked"}} {
		var b strings.Builder
		var failure error
		if tc.result == "blocked" {
			failure = errors.New("blocked")
		}
		err := (gitReport{}).finish(&b, mode, tc.result, failure)
		var got gitReport
		if !errors.Is(err, failure) || json.Unmarshal([]byte(b.String()), &got) != nil || got.Alert != tc.alert {
			t.Fatal(b.String(), err)
		}
	}
	c := &api.Client{Token: "test", Addrs: []string{"https://example.com"}, HTTP: &http.Client{Transport: handlerTransport{http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("unexpected API call") })}}}
	var out strings.Builder
	err := (gitSource{repo: t.TempDir(), dir: "prod", set: "prod"}).reconcile(t.Context(), &out, c, mode)
	if err == nil || !strings.Contains(out.String(), `"alert":"failed"`) {
		t.Fatal(out.String(), err)
	}
}
