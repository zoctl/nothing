package server

import (
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
)

func TestPushGrant(t *testing.T) {
	const base = "https://example.com"
	const policy = "role release push/build\n" + opsBinding
	const workflow = "kind: Workflow\nname: build\nspec: {inputs: {ref: main, target: test}, concurrency: queue, jobs: {compile: {run: {exec: echo}}}}\n"
	file := filepath.Join(t.TempDir(), "roles")
	replaceWorkerKeys(t, file, policy)
	ss, _ := testServers(t, 3, "https", Config{Audit: true, OperatorRolesFile: file})
	s, f := leader(t, ss)
	apply := func(wf string) { results(t, call(t, s, "POST", "/v1/apply", tok, wf)) }
	apply(workflow)
	obj := s.store.Get("Workflow", "build")
	scope := fmt.Sprintf("workflow/build/%d/%d", obj.UID, obj.Generation)
	cred, err := PushToken(tok, "ops", scope, time.Hour)
	if err != nil || CanMint(cred) || ValidateBackup(cred, "", "", true) == nil {
		t.Fatal("credential type", err)
	}
	path := base + pushPath("build")
	probe := func(action, name string, want bool) {
		t.Helper()
		p, err := AccessPath(action, "workflow/"+name)
		if err != nil {
			t.Fatal(err)
		}
		w := call(t, f, "GET", base+p, cred, nil)
		if w.Code != 200 || strings.TrimSpace(w.Body.String()) != fmt.Sprintf(`{"allowed":%t}`, want) {
			t.Fatal(action, name, w.Code, w.Body)
		}
	}
	probe("push", "build", true)
	probe("push", "other", false)
	probe("run", "build", false)
	commit := strings.Repeat("a", 40)
	body := `"` + commit + `"`
	for _, p := range []string{pushPath("build"), path + "?priority=1", path + "?", base + pushPath("other"), base + "/v1/workflows/build/run", base + "/v1/workflows/%62uild/push", base + "/v1/apply"} {
		if w := call(t, f, "POST", p, cred, body); w.Code != 401 {
			t.Fatal(p, w.Code)
		}
	}
	for _, b := range []string{`"main"`, body + body, `"` + strings.Repeat("0", 64) + `"`, `{"inputs":{"ref":"main"},"priority":1}`} {
		if w := call(t, f, "POST", path, cred, b); w.Code != 400 {
			t.Fatal(b, w.Code)
		}
	}
	if len(s.list("Run")) != 0 {
		t.Fatal("unexpected start")
	}
	one := started(t, call(t, f, "POST", path, cred, body))
	r := getRun(t, s, one.Run)
	if r.Spec.By != "push ops" || r.Spec.Key != "git:"+commit || r.Spec.Inputs["ref"] != commit || r.Spec.Inputs["target"] != "test" || r.Spec.Priority != 0 {
		t.Fatal("incorrect build")
	}
	found := false
	page := s.store.Audit()
	if err := page.Check(page.Index, nil); err != nil {
		t.Fatal(err)
	}
	for _, e := range page.Records {
		if e.Object == r.Ref() && e.Action == "create" && e.Actor == "push/ops" {
			found = true
		}
	}
	if !found {
		t.Fatal("missing push audit record")
	}
	if same := started(t, call(t, f, "POST", path, cred, body)); !same.Existing || same.Run != one.Run {
		t.Fatal("lost dedup")
	}
	next := `"` + strings.Repeat("b", 64) + `"`
	if two := started(t, call(t, f, "POST", path, cred, next)); two.Run == one.Run {
		t.Fatal("grant not reusable across status changes")
	}
	post := func(want int) {
		t.Helper()
		w := call(t, f, "POST", path, cred, `"`+strings.Repeat("c", 40)+`"`)
		if w.Code != want {
			t.Fatal(w.Code, w.Body)
		}
	}
	s.beforeWrite = func() { s.beforeWrite = nil; replaceWorkerKeys(t, file, policy+"revoke "+tokenHash(cred)+"\n") }
	post(409)
	post(401)
	probe("push", "build", false)
	replaceWorkerKeys(t, file, policy)
	s.beforeWrite = func() { s.beforeWrite = nil; apply(strings.Replace(workflow, "echo", "changed", 1)) }
	post(409)
	post(409)
	if len(s.list("Run")) != 2 {
		t.Fatal("stale or revoked credential started a build")
	}
}

func TestPushConflicts(t *testing.T) {
	file := filepath.Join(t.TempDir(), "roles")
	replaceWorkerKeys(t, file, "role release push/build\n"+opsBinding)
	ss, _ := testServers(t, 1, "https", Config{Audit: true, OperatorRolesFile: file})
	s, _ := leader(t, ss)
	const workflow = "kind: Workflow\nname: build\nspec: {inputs: {ref: main, target: test}, concurrency: replace, jobs: {compile: {run: {exec: echo}}}}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, workflow))
	obj := s.store.Get("Workflow", "build")
	commit := strings.Repeat("a", 40)
	push := func(uid uint64, id string) {
		t.Helper()
		cred, err := PushToken(tok, "ops", fmt.Sprintf("workflow/build/%d/1", uid), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		w := call(t, s, "POST", "https://example.com"+pushPath("build"), cred, `"`+id+`"`)
		if w.Code != 409 {
			t.Fatal(w.Code, w.Body)
		}
	}
	push(obj.UID+1, commit)
	if len(s.list("Run")) != 0 {
		t.Fatal("wrong UID started a build")
	}
	start := RunRequest{Inputs: map[string]string{"ref": commit, "target": "other"}, Key: "git:" + commit}
	one := started(t, call(t, s, "POST", "/v1/workflows/build/run", tok, start))
	push(obj.UID, commit)                  // Same key but other inputs.
	push(obj.UID, strings.Repeat("b", 40)) // Would cancel the first build.
	if len(s.list("Run")) != 1 || getRun(t, s, one.Run).Spec.Cancel {
		t.Fatal("replaced an active build")
	}
}

func TestPushPolicy(t *testing.T) {
	const scope = "workflow/build/7/2"
	cfg := Config{Token: tok, Scheme: "https", Audit: true, OperatorRolesFile: filepath.Join(t.TempDir(), "roles")}
	replaceWorkerKeys(t, cfg.OperatorRolesFile, "role release push/build\n"+opsBinding)
	cred, err := PushToken(tok, "ops", scope, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	check := func(c Config, token string, want int) {
		t.Helper()
		s := &Server{cfg: c}
		h := s.Authenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
		if got := serve(h, "POST", "https://example.com"+pushPath("build"), token, nil).Code; got != want {
			t.Fatal(got, "want", want)
		}
	}
	check(cfg, cred, 204)
	check(cfg, strings.Replace(cred, "/7/2", "/7/3", 1), 401)
	now := time.Now().Unix()
	check(cfg, signNamed(tok, api.PushPrefix, "ops", "~"+scope, now-60, now-1)+"~"+scope, 401)
	wrong, _ := PushToken(tok, "ops", "workflow/other/7/2", time.Hour)
	check(cfg, wrong, 401)
	cfg.PlainFallback = true
	check(cfg, cred, 401)
	cfg.PlainFallback = false
	cfg.Audit = false
	check(cfg, cred, 401)
	cfg.Audit = true
	cfg.OperatorRolesFile = ""
	check(cfg, cred, 401)
}
