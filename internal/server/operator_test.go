package server

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/store"
)

const opsBinding = "bind ops release 2020-01-01T00:00:00Z\n"

func TestOperatorRoles(t *testing.T) {
	const base = "https://example.com"
	file := filepath.Join(t.TempDir(), "roles")
	cfg := Config{Namespaces: Namespaces{"blue": {Services: []string{"web", "api"}, MaxReplicas: 3, Scalers: []string{"ops"}, Deployers: []string{"ops"}}}}
	cfg.Token, cfg.Scheme, cfg.OperatorRolesFile = tok, "https", file
	cfg.StageSigner = &StageSigner{}
	s := &Server{cfg: cfg}
	h := s.Authenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	probe := func(action, resource, cred string, want bool) {
		t.Helper()
		path, err := AccessPath(action, resource)
		if err != nil {
			t.Fatal(err)
		}
		w := serve(h, "GET", base+path, cred, nil)
		if w.Code != 200 || w.Body.String() != fmt.Sprintf("{\"allowed\":%t}\n", want) {
			t.Fatalf("%s %s: HTTP %d, wanted allowed=%t", action, resource, w.Code, want)
		}
		method, path := accessTarget(action, resource)
		code := 401
		if want {
			code = 204
		}
		if w := serve(h, method, base+path, cred, nil); w.Code != code {
			t.Fatalf("%s %s: HTTP %d want %d", action, resource, w.Code, code)
		}
	}
	const good = "role release read/status read/events read/upgrade/status read/canary/web read/rotation/db promote/web rollback/route/web rollback/service/web scale/blue/web deploy/blue/web stage run/build\n" + opsBinding
	replaceWorkerKeys(t, file, good)
	observer, err := ObserverToken(tok, "ops", time.Minute, "status", "events", "metrics", "canary/web/1/2", "upgrade/status")
	if err != nil {
		t.Fatal(err)
	}
	other, err := ObserverToken(tok, "guest", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, read := range []string{"status", "events", "upgrade/status", "canary/web/1/2"} {
		probe("get", read, observer, true)
	}
	probe("get", "metrics", observer, false)
	probe("get", "canary/web/1/3", observer, false)
	for _, read := range []string{"rotation/db/7", "rotation/other/7"} {
		cred, err := ObserverToken(tok, "ops", time.Minute, read)
		if err != nil {
			t.Fatal(err)
		}
		probe("get", read, cred, read == "rotation/db/7")
		probe("get", "rotation/db/8", cred, false)
		probe("reveal", "secret/db", cred, false)
	}
	probe("get", "status", other, false)
	for _, tc := range []struct {
		action, resource string
		allow            bool
	}{
		{"promote", "route/web/3/25", true}, {"promote", "route/api/3/25", false},
		{"rollback", "route/web/1/2/1", true}, {"rollback", "service/web/1/2/1", true}, {"rollback", "service/api/1/2/1", false},
		{"scale", "blue/web/1/2/3", true}, {"scale", "blue/api/1/2/3", false},
		{"deploy", "blue/web/1/2/" + strings.Repeat("a", 64), true}, {"deploy", "blue/api/1/2/" + strings.Repeat("a", 64), false},
		{"run", "workflow/build/1/2", true}, {"run", "workflow/other/1/2", false},
		{"stage", strings.Repeat("b", 64), true},
	} {
		_, path := accessTarget(tc.action, tc.resource)
		cred, err := mintPromoter(tok, "ops", path, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		probe(tc.action, tc.resource, cred, tc.allow)
		probe(tc.action, tc.resource, observer, false)
	}
	replaceWorkerKeys(t, file, good+"revoke "+tokenHash(observer)+"\n")
	probe("get", "status", observer, false)
	second, err := ObserverToken(tok, "ops", time.Minute, "status")
	if err != nil {
		t.Fatal(err)
	}
	probe("get", "status", second, true)
	replaceWorkerKeys(t, file, strings.Replace(good, "2020-", "2099-", 1))
	probe("get", "status", second, false)
	for _, bad := range []string{
		"role", "role duplicate read/status read/status", "role second read/canary/web/1/3", "role second read/rotation/db/1",
		"role all *", "role other apply/web", "role release read/events", opsBinding,
		"bind person unknown 2020-01-01T00:00:00Z", "bind invalid release 2020-01-01T00:00:00.1Z",
		"revoke invalid", "deny ops",
	} {
		replaceWorkerKeys(t, file, good+bad)
		probe("get", "status", second, false)
	}
	replaceWorkerKeys(t, file, good)
	probe("get", "status", second, true)
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	probe("get", "status", second, false)
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	probe("get", "status", second, false)
	probe("get", "status", tok, true)
	replaceWorkerKeys(t, file, "")
	probe("get", "status", second, false)
}

func TestOperatorRevocation(t *testing.T) {
	const policy = "role release run/build\n" + opsBinding
	file := filepath.Join(t.TempDir(), "roles")
	replaceWorkerKeys(t, file, policy)
	ss, _ := testServers(t, 3, "https", Config{OperatorRolesFile: file})
	s, f := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Workflow\nname: build\nspec: {jobs: {test: {run: {exec: test}}}}\n"))
	o := s.Store().Get("Workflow", "build")
	scope := fmt.Sprintf("workflow/build/%d/%d", o.UID, o.Version)
	cred, err := WorkflowStartToken(tok, "ops", scope, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	h := f.Authenticated(f.Handler())
	start := func(want int) {
		t.Helper()
		w := serve(h, "POST", "https://example.com"+workflowStartTarget(scope), cred, nil)
		if w.Code != want {
			t.Fatalf("HTTP %d want %d", w.Code, want)
		}
	}
	// Revoke while the leader is preparing a write already authorized on both servers.
	s.beforeWrite = func() {
		s.beforeWrite = nil
		replaceWorkerKeys(t, file, policy+"revoke "+tokenHash(cred)+"\n")
	}
	start(409)
	start(401)
	if s.Store().Get("Workflow", "build").Version != o.Version {
		t.Fatal("revoked request started a Run")
	}
	replaceWorkerKeys(t, file, policy)
	start(200)
}

func TestOperatorGuard(t *testing.T) {
	const policy = "role release read/events\n" + opsBinding
	file := filepath.Join(t.TempDir(), "roles")
	replaceWorkerKeys(t, file, policy)
	s := &Server{cfg: Config{OperatorRolesFile: file}}
	p := s.operators.load(file)
	prior := errors.New("stale revision")
	check, err := s.operatorGuard(p, func() error { return prior })
	if err != nil || check() != prior {
		t.Fatal("lost prior check")
	}
	check, err = s.operatorGuard(p, nil)
	if err != nil || check() != nil {
		t.Fatal("unchanged roles rejected")
	}
	replaceWorkerKeys(t, file, "")
	s.operators.load(file)
	replaceWorkerKeys(t, file, policy)
	s.operators.load(file)
	if check() != store.ErrConflict {
		t.Fatal("restoring a binding reauthorized a queued write")
	}
}
