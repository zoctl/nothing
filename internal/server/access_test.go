package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAccessCheck(t *testing.T) {
	worker := workerPrefix + strings.Repeat("a", 64)
	backup := BackupPrefix + strings.Repeat("b", 64)
	observer, err := ObserverToken(tok, "on-call", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	incident, err := ObserverToken(tok, "incident", time.Minute, "events", "status")
	if err != nil {
		t.Fatal(err)
	}
	upgrades, err := ObserverToken(tok, "ci", time.Minute, "upgrade/status")
	if err != nil {
		t.Fatal(err)
	}
	canary, err := ObserverToken(tok, "ci", time.Minute, "canary/web/7/2")
	if err != nil {
		t.Fatal(err)
	}
	promoter, err := PromoterToken(tok, "ci", "web", 41, 25, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	restore, err := RollbackToken(tok, "ops", "service/web/7/20/3", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	start, err := WorkflowStartToken(tok, "builder", "workflow/build/7/20", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	keys := filepath.Join(t.TempDir(), "keys")
	replaceWorkerKeys(t, keys, workerLines(worker, "other"))
	// No store, agent or Raft node: all the answers must come from policy alone.
	s := &Server{cfg: Config{Token: tok, Scheme: "https", Workers: Workers{"alice": {}, "bob": {}}, WorkerKeysFile: keys, BackupTokenSHA256: tokenHash(backup)}}
	h := s.Authenticated(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("dispatched the operation") }))
	check := func(operation, token string, want bool) {
		t.Helper()
		verb, target, _ := strings.Cut(operation, " ")
		path, err := AccessPath(verb, target)
		if err != nil {
			t.Fatal(operation, err)
		}
		r := httptest.NewRequest("GET", "https://example.com"+path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("X-Nothing-By", "administrator")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || w.Body.String() != fmt.Sprintf("{\"allowed\":%t}\n", want) {
			t.Fatalf("%s: got HTTP %d, expected allowed=%t only", operation, w.Code, want)
		}
	}
	for _, op := range []string{
		"promote route/web/41/25", "promote route/web/41/100", "promote route/web/42/25", "promote route/other/41/25",
		"rollback service/web/7/20/3", "rollback service/web/7/20/2", "rollback route/web/7/20/3",
		"preempt instance/web-1", "get audit", "stage route/web",
		"get status", "get targets", "get metrics", "get events", "get upgrade/status", "get node/alice", "get svc/web",
		"get canary/web/7/2", "get canary/web/7/3", "get canary/web/8/2", "get canary/other/7/2", "get route/web",
		"get Secret/db", "reveal secret/db", "deploy service/web", "apply jobs/first",
		"run workflow/build/7/20", "run workflow/build/7/21", "run workflow/build/8/20", "run workflow/other/7/20",
		"run workflow/build", "run workflow/other", "heartbeat node/alice", "heartbeat node/bob",
		"report node/alice", "report node/bob", "watch assignments", "export snapshot",
	} {
		check(op, tok, true)
		check(op, "bad", false)
		check(op, CallbackToken(worker, "alice"), false)
		check(op, ScrapeToken(tok), op == "get targets" || op == "get metrics")
		check(op, observer, op == "get status" || op == "get targets" || op == "get metrics")
		check(op, incident, op == "get events" || op == "get status")
		check(op, upgrades, op == "get upgrade/status")
		check(op, canary, op == "get canary/web/7/2")
		check(op, promoter, op == "promote route/web/41/25")
		check(op, restore, op == "rollback service/web/7/20/3")
		check(op, start, op == "run workflow/build/7/20")
		check(op, RunToken(tok, "build"), op == "run workflow/build")
		check(op, backup, op == "export snapshot")
		check(op, worker, op == "heartbeat node/alice" || op == "report node/alice" || op == "watch assignments")
	}
	digest := strings.Repeat("c", 64)
	stage, err := StageToken(tok, "release", digest, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	check("stage "+digest, stage, false)
	s.cfg.StageSigner = &StageSigner{}
	check("stage "+digest, stage, true)
	check("stage "+strings.Repeat("d", 64), stage, false)
	check("stage route/web", stage, false)
	check("deploy service/web", stage, false)
	now := time.Now().Unix()
	check("get metrics", signObserver(tok, "ops", now-60, now), false)
	replaceWorkerKeys(t, keys, "")
	check("watch assignments", worker, false)
	check("report node/alice", worker, false)
	s.cfg.BackupTokenSHA256 = ""
	check("export snapshot", backup, false)
	s.cfg.BackupKeysFile = filepath.Join(t.TempDir(), "backup")
	replaceWorkerKeys(t, s.cfg.BackupKeysFile, tokenHash(backup)+" "+futureExpiry+"\n")
	check("export snapshot", backup, true)
	check("get status", backup, false)
	replaceWorkerKeys(t, s.cfg.BackupKeysFile, "")
	check("export snapshot", backup, false)
	s.cfg.PlainFallback = true
	check("stage "+digest, stage, false)
	check("get upgrade/status", upgrades, false)
	check("get canary/web/7/2", canary, false)
	check("get events", incident, true)
}

func TestAccessCheckRefusals(t *testing.T) {
	const base = "https://example.com" + accessPath
	const query = "?action=deploy&resource=service/web"
	s := &Server{cfg: Config{Token: tok, Scheme: "https"}}
	h := s.Authenticated(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("reached API") }))
	check := func(method, target, body string, want int, tokens ...string) {
		t.Helper()
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		for _, v := range tokens {
			r.Header.Add("Authorization", "Bearer "+v)
		}
		r.Header.Set("X-Forwarded-Proto", "https")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || strings.Contains(w.Body.String(), "private-") || strings.Contains(w.Body.String(), "allowed") {
			t.Fatalf("expected clean HTTP %d, got %d", want, w.Code)
		}
	}
	check("GET", "http://example.com"+accessPath+query, "", 403, tok)
	check("GET", base+query, "", 401)
	check("GET", base+query, "", 401, tok, tok)
	check("GET", base+query, "private-body", 400, tok)
	check("POST", base+query, "", 400, tok)
	check("GET", strings.Replace(base, "auth", "%61uth", 1)+query, "", 400, tok)
	for _, q := range []string{
		"", query + "&action=get", query + "&resource=service/db", query + "&as=admin",
		query + "%2F..", query + "%FF", "?action=run&resource=service/web",
		"?action=apply&resource=node/web", "?action=get&resource=secret/private-foo%3Freveal=1",
		"?action=private-verb&resource=status",
	} {
		check("GET", base+q, "", 400, tok)
	}
	s.cfg.Token = ""
	check("GET", base+query, "", 403, tok)
}
