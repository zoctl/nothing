package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/zoctl/nothing/internal/agent"
	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestGitControllerPins(t *testing.T) {
	const base = "name: node1\nadvertise: a:1\nservers: [a:1]\ntoken: x\nserver: true\ntls: {ca: ca, cert: cert, key: key}\ngitRepositories: "
	if _, err := agent.Parse([]byte(base + "[{pin: prod/2/5}]")); err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"null", "[]", "[{pin: prod/2/5, approvedCommit: short}]", "[{pin: prod/2/5},{pin: prod/3/5}]", "[{pin: prod/2/1}]", "[{pin: prod/2/5, branch: main}]"} {
		if _, err := agent.Parse([]byte(base + v)); err == nil {
			t.Error(v)
		}
	}
}
func TestGitController(t *testing.T) {
	id := strings.Repeat("a", 40)
	for _, tc := range []struct {
		approve, mode, result string
		version               uint64
	}{{"", "report", "preview", 5}, {id, "sync", "applied", 5}, {id, "approval", "failed", 5}, {id, "sync", "failed", 6}, {strings.Repeat("b", 40), "sync", "failed", 5}} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			policy := spec.Repository{Meta: spec.Meta{Kind: spec.KindRepository, Name: "prod", UID: 2, Version: tc.version}, Spec: spec.RepositorySpec{URL: "https://example.com/repo.git", Branch: "main", Path: "env/prod", Interval: spec.Duration(time.Minute), Mode: tc.mode}}
			if tc.mode == "sync" {
				policy.Spec.ApprovedCommit = id
			}
			var term atomic.Uint64
			var loads, runs, stopped atomic.Int32
			var log string
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Nothing-Forwarded") == "" || r.URL.Path != "/v1/objects/Repository/prod" {
					t.Error("unexpected API request")
				}
				loads.Add(1)
				json.NewEncoder(w).Encode(policy.Object())
			})
			c := &api.Client{Token: "test", Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
			g := gitController{client: c, readyTerm: term.Load, logf: func(f string, a ...any) { log = fmt.Sprintf(f, a...) }, run: func(p *gitPass, ctx context.Context, out io.Writer, c *api.Client, s gitSource, m gitMode) error {
				runs.Add(1)
				if s.approve != tc.approve || m.interval != time.Minute || m.remote.branch != "main" {
					t.Error("bad approval")
				}
				if runs.Load() > 1 {
					<-ctx.Done()
					stopped.Add(1)
					return ctx.Err()
				}
				return (gitReport{Commit: id, Missing: []string{"Config/private"}}).finish(out, m, tc.result, nil)
			}}
			go g.watch(ctx, []agent.GitRepository{{Pin: "prod/2/5", ApprovedCommit: tc.approve}})
			synctest.Wait()
			if loads.Load() != 0 {
				t.Fatal("follower read")
			}
			term.Store(1)
			time.Sleep(time.Second)
			synctest.Wait()
			if loads.Load() != 1 || !strings.Contains(log, "result="+tc.result) || strings.Contains(log, "private") || (runs.Load() == 0) != (tc.result == "failed") {
				t.Fatalf("loads=%d runs=%d log=%q", loads.Load(), runs.Load(), log)
			}
			if runs.Load() > 0 {
				time.Sleep(time.Minute)
				synctest.Wait()
				term.Store(0)
				time.Sleep(time.Second)
				synctest.Wait()
				if stopped.Load() != 1 {
					t.Fatal("did not cancel in-flight comparison")
				}
			}
			cancel()
			synctest.Wait()
		})
	}
}
func TestGitPass(t *testing.T) {
	repo, git, write := manifestCheckout(t)
	write("env/prod/a.yaml", "kind: Config\nname: app\nlabels: {gitset: prod}\nspec: {data: {key: value}}\n")
	git("add", ".")
	git("commit", "-qm", "app")
	git("branch", "tracked")
	head := git("rev-parse", "HEAD")
	for _, lose := range []bool{false, true} {
		s, m, err := parseSync(strings.Fields(repoArgs + "-reconcile -watch -o json"))
		if err != nil {
			t.Fatal(err)
		}
		s.dir, s.approve = "env/prod", head
		m.remote = &gitRemote{"file://" + repo, "tracked", "file"}
		m.interval = time.Minute
		current := true
		writes := 0
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "GET" {
				fmt.Fprint(w, "[]")
				return
			}
			if r.URL.Query().Get("dry") == "1" {
				current = !lose
			} else {
				writes++
			}
			fmt.Fprint(w, `[{"ref":"Config/app","action":"created"}]`)
		})
		p := &gitPass{base: handlerTransport{h}, current: func() bool { return current }}
		c := &api.Client{Token: "test", Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: p}}
		var report gitPassReport
		err = p.run(t.Context(), &report, c, s, m)
		if lose && (err == nil || writes != 0 || report.Result != "unconfirmed") || !lose && (err != nil || writes != 1 || report.Result != "applied") {
			t.Fatalf("term loss=%t writes=%d result=%s err=%v", lose, writes, report.Result, err)
		}
	}
}
