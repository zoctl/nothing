package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/store"
)

func TestNamespaceAdmin(t *testing.T) {
	const base = "https://example.com"
	const blue = "/v1/namespaces/blue"
	const apply = blue + "/apply"
	const list = blue + "/objects/Service"
	const web = "kind: Service\nname: web\nspec: {run: {exec: web}}\n"
	const policy = "role release admin/blue admin/red\n" + opsBinding
	file := filepath.Join(t.TempDir(), "roles")
	replaceWorkerKeys(t, file, policy)
	cfg := namespaceConfig()
	cfg.OperatorRolesFile = file
	cfg.Namespaces["red"] = ServiceNamespace{Services: []string{"other"}, MaxReplicas: 3}
	ss, _ := testServers(t, 3, "https", cfg)
	s, f := leader(t, ss)
	cred, err := NamespaceAdminToken(tok, "ops", "blue", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	probe := func(action, resource string, want bool) {
		t.Helper()
		path, err := AccessPath(action, resource)
		if err != nil {
			t.Fatal(err)
		}
		w := call(t, f, "GET", base+path, cred, nil)
		if w.Code != 200 || strings.TrimSpace(w.Body.String()) != fmt.Sprintf(`{"allowed":%t}`, want) {
			t.Fatal(action, resource, w.Code, w.Body)
		}
	}
	probe("admin", "namespace/blue", true)
	probe("admin", "namespace/red", false)
	probe("apply", "service/web", false)
	probe("get", "service/web", false)
	probe("export", "snapshot", false)
	probe("heartbeat", "node/first", false)
	for _, path := range []string{"/v1/apply", "/v1/apply-checked", "/v1/namespaces/red/apply", apply + "?generation=1", apply + "?dry=1&dry=", blue + "/%61pply", "/v1/snapshot", "/v1/nodes/first/heartbeat", "/raft/append"} {
		if w := call(t, f, "POST", base+path, cred, web); w.Code != 401 {
			t.Fatal(path, w.Code)
		}
	}
	for _, path := range []string{list + "/other", list + "?index=1", list + "?index=0&index=1", list + "?reveal=1", blue + "/objects/Secret", "/v1/watch", "/v1/objects/Service", "/v1/audit"} {
		if w := call(t, s, "GET", base+path, cred, nil); w.Code != 401 {
			t.Fatal(path, w.Code)
		}
	}
	if w := call(t, f, "POST", apply, cred, web); w.Code != 401 {
		t.Fatal("plaintext", w.Code)
	}
	if w := call(t, f, "DELETE", base+list+"/web", cred, nil); w.Code != 401 {
		t.Fatal("delete", w.Code)
	}
	post := func(body string, want int) {
		t.Helper()
		w := call(t, f, "POST", base+apply, cred, body)
		if w.Code != want {
			t.Fatalf("got %d want %d: %s", w.Code, want, w.Body)
		}
	}
	other := strings.Replace(web, "name: web", "name: other", 1)
	managed := strings.Replace(web, "name: web", "name: api\nlabels: {gitset: prod}", 1)
	post(web+"---\n"+other, 400)
	post(web+"---\nkind: Config\nname: api\nspec: {data: {a: b}}\n", 400)
	post(strings.Replace(web, "run:", "replicas: 4, run:", 1), 400)
	post(managed, 409)
	results(t, call(t, f, "POST", base+apply+"?dry=1", cred, web))
	if len(s.list("Service")) != 0 {
		t.Fatal("unexpected partial or dry write")
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, other+"---\n"+managed))
	post(strings.Replace(web, "name: web", "name: api", 1), 409)
	s.beforeWrite = func() { s.beforeWrite = nil; replaceWorkerKeys(t, file, policy+"revoke "+tokenHash(cred)+"\n") }
	post(web, 409)
	post(web, 401)
	probe("admin", "namespace/blue", false)
	if s.store.Get("Service", "web") != nil {
		t.Fatal("revoked grant committed")
	}
	replaceWorkerKeys(t, file, "role release read/events\n"+opsBinding)
	post(web, 401)
	replaceWorkerKeys(t, file, policy)
	post(web, 200)
	post(strings.Replace(web, "exec: web", "exec: next", 1), 200)
	// Replanning after a concurrent change must respect new Git ownership.
	s.beforeWrite = func() {
		s.beforeWrite = nil
		results(t, call(t, s, "POST", "/v1/apply", tok, strings.Replace(managed, "name: api", "name: web", 1)))
	}
	post(web, 409)
	if s.store.Get("Service", "web").Labels["gitset"] != "prod" {
		t.Fatal("overwrote new Git owner")
	}
	for _, path := range []string{list + "?selector=&index=0&wait=5m", list + "/web?index=0&wait=5m"} {
		w := call(t, s, "GET", base+path, cred, nil)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"name":"web"`) || strings.Contains(w.Body.String(), `"name":"other"`) || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal(path, w.Code)
		}
	}
	writes := 0
	for _, r := range s.store.Audit().Records {
		if r.Object == "Service/web" && r.Actor == "admin/ops" {
			writes++
		}
	}
	if writes != 2 {
		t.Fatal("named audit writes", writes)
	}
}

func TestNamespaceAdminPolicy(t *testing.T) {
	cfg := namespaceConfig()
	cfg.Token, cfg.Scheme = tok, "https"
	cfg.OperatorRolesFile = filepath.Join(t.TempDir(), "roles")
	replaceWorkerKeys(t, cfg.OperatorRolesFile, "role release admin/blue\n"+opsBinding)
	cred, err := NamespaceAdminToken(tok, "ops", "blue", time.Minute)
	if err != nil || clusterKey(cred) || ValidateBackup(cred, "", "", true) == nil {
		t.Fatal("credential type", err)
	}
	if _, err := NamespaceAdminToken(cred, "ops", "blue", time.Minute); err == nil {
		t.Fatal("minted from a grant")
	}
	check := func(c Config, token string, duplicate bool, want int) {
		t.Helper()
		s := &Server{cfg: c}
		req := httptest.NewRequest("GET", "https://example.com/v1/namespaces/blue/objects/Service", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		if duplicate {
			req.Header.Add("Authorization", "Bearer "+tok)
		}
		w := httptest.NewRecorder()
		s.Authenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })).ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("got %d want %d", w.Code, want)
		}
	}
	check(cfg, cred, false, 204)
	check(cfg, cred, true, 401)
	check(cfg, cred+"a", false, 401)
	now := time.Now().Unix()
	if expiryGuard(now, nil)() != store.ErrConflict {
		t.Fatal("expired write allowed at append")
	}
	check(cfg, signNamed(tok, api.NamespaceAdminPrefix, "ops", "admin/blue", now-60, now), false, 401)
	check(cfg, signNamed(tok, api.NamespaceAdminPrefix, "ops", "admin/blue", now, now+901), false, 401)
	c := cfg
	c.Audit = false
	check(c, cred, false, 401)
	c = cfg
	c.PlainFallback = true
	check(c, cred, false, 401)
	c = cfg
	c.OperatorRolesFile = ""
	check(c, cred, false, 401)
	c.Token = ""
	check(c, cred, false, 401)
}
