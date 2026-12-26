package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func namespaceConfig() Config {
	return Config{Audit: true, Namespaces: Namespaces{"blue": {Services: []string{"web", "api"}, MaxReplicas: 3, Scalers: []string{"oncall"}}}}
}

func TestNamespaceQuota(t *testing.T) {
	ss, _ := testServers(t, 1, "https", namespaceConfig())
	s, _ := leader(t, ss)
	const web = "kind: Service\nname: web\nspec:\n  run: {exec: web}\n"
	const api = "kind: Service\nname: api\nspec:\n  run: {exec: api}\n"
	apply := func(body string) { t.Helper(); results(t, call(t, s, "POST", "/v1/apply", tok, body)) }
	reject := func(path string, body any) {
		t.Helper()
		r := call(t, s, "POST", path, tok, body)
		if r.Code != 400 || !strings.Contains(r.Body.String(), errQuota.Error()) {
			t.Fatalf("expected quota error: %d %s", r.Code, r.Body)
		}
	}
	over := web + "---\n" + api + "  replicas: 3\n"
	for _, path := range []string{"/v1/apply?dry=1", "/v1/apply"} {
		reject(path, over)
	}
	objs, err := spec.ParseYAML([]byte(over))
	if err != nil {
		t.Fatal(err)
	}
	reject("/v1/apply-checked", map[string]any{"objects": objs, "expect": map[string]Match{"Service/web": {}, "Service/api": {}}})
	reject("/v1/apply", web+"  every: true\n")
	if len(s.list(spec.KindService)) != 0 {
		t.Fatal("partial apply")
	}
	apply(web + "  replicas: 2\n---\n" + api)
	apply(api + "  replicas: 2\n---\n" + web)
	reject("/v1/objects/Service/web/rollback", nil)
	apply(strings.Replace(web, "name: web", "name: other", 1) + "  every: true\n")
}

func TestNamespaceGuardQuota(t *testing.T) {
	ss, _ := testServers(t, 1, "https", namespaceConfig())
	s, _ := leader(t, ss)
	const web = "kind: Service\nname: web\nspec:\n  run: {exec: web}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, web+"  replicas: 3\n"))
	results(t, call(t, s, "POST", "/v1/apply", tok, web+"  rollout: {guard: {timeout: 1s, observe: 100ms}}\n---\nkind: Service\nname: api\nspec: {run: {exec: api}}\n"))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		o := s.store.Get(spec.KindService, "web")
		service, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
		if err != nil {
			t.Fatal(err)
		}
		if service.Status.Guard.Result != "" || ctx.Err() != nil {
			if service.Status.Guard.Result != "incomplete" || service.Spec.ReplicaCount() != 1 || service.Generation != 2 {
				t.Fatalf("quota-blocked rollback: %+v", service.Status.Guard)
			}
			return
		}
		s.store.Wait(ctx, o.Version, spec.KindService)
	}
}

func TestNamespaceQuotaReadSet(t *testing.T) {
	s := &Server{store: store.New(), cfg: namespaceConfig()}
	put := func(name string, n int) store.Op {
		return store.Put(&spec.Object{Meta: spec.Meta{Kind: spec.KindService, Name: name}, Spec: []byte(fmt.Sprintf(`{"replicas":%d}`, n))})
	}
	check := func(atomic bool, ops ...store.Op) (func() error, error) {
		return s.quotaCheck(&store.Batch{Atomic: atomic, Ops: ops}, func() error { return context.Canceled })
	}
	if err := guardWrite(s.store, put("web", 1)); err != nil {
		t.Fatal(err)
	}
	stale, err := check(true, put("api", 2))
	if err != nil || !errors.Is(stale(), context.Canceled) {
		t.Fatal("lost prior check", err)
	}
	if err := guardWrite(s.store, put("web", 3)); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(stale(), store.ErrConflict) {
		t.Fatal("double-spent capacity")
	}
	if _, err := check(false, put("web", 1), put("api", 2)); !errors.Is(err, errQuota) {
		t.Fatal("counted a conditional reduction", err)
	}
	if err := guardWrite(s.store, put("web", 6)); err != nil {
		t.Fatal(err)
	}
	if _, err := check(true, put("web", 5)); err != nil {
		t.Fatal("blocked a reduction", err)
	}
	if _, err := check(true, put("web", 5), put("api", 1)); !errors.Is(err, errQuota) {
		t.Fatal("allowed growth above quota", err)
	}
}

func reviewedService(t *testing.T, cfg Config) (*Server, *Server, *spec.Object) {
	t.Helper()
	ss, _ := testServers(t, 3, "https", cfg)
	s, follower := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Service\nname: web\nlabels: {team: dev}\nspec: {minAvailable: 1, run: {exec: web}}\n"))
	// Wait for the first controller status write before pinning a version.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	o := s.store.Get(spec.KindService, "web")
	for len(o.Status) == 0 {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		s.store.Wait(ctx, o.Version, spec.KindService)
		o = s.store.Get(spec.KindService, "web")
	}
	return s, follower, o
}

func TestNamespaceScale(t *testing.T) {
	s, follower, o := reviewedService(t, namespaceConfig())
	const base = "https://example.com"
	scope := fmt.Sprintf("blue/web/%d/%d/2", o.UID, o.Version)
	mint := func(actor, scope string) string {
		t.Helper()
		token, err := ScaleToken(tok, actor, scope, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	token := mint("oncall", scope)
	post := func(scope, cred string, body any, want int) {
		t.Helper()
		r := call(t, follower, "POST", base+ScalePath(scope), cred, body)
		if r.Code != want {
			t.Fatalf("%s: HTTP %d want %d: %s", scope, r.Code, want, r.Body)
		}
	}
	can := func(cred, resource string, want bool) {
		t.Helper()
		path, err := AccessPath("scale", resource)
		if err != nil {
			t.Fatal(err)
		}
		r := serve(s.Authenticated(s.Handler()), "GET", base+path, cred, nil)
		if r.Code != 200 || r.Body.String() != fmt.Sprintf("{\"allowed\":%t}\n", want) {
			t.Fatal(r.Code, r.Body)
		}
	}
	can(token, scope, true)
	can(mint("other", scope), scope, false)
	can(tok, strings.Replace(scope, "blue", "red", 1), false)
	post(scope, mint("other", scope), nil, 403)
	post(scope, token, `{"spec":{}}`, 401)
	for _, count := range []string{"0", "4"} {
		other := scope[:len(scope)-1] + count
		can(token, other, false)
		post(other, token, nil, 401)
		post(other, mint("oncall", other), nil, 400)
	}
	if call(t, s, "POST", base+"/v1/apply", token, nil).Code != 401 {
		t.Fatal("accepted full deploy")
	}
	post(scope, token, nil, 200)
	post(scope, token, nil, 409)
	cur := s.store.Get(spec.KindService, "web")
	svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](cur)
	if err != nil || svc.Spec.ReplicaCount() != 2 || svc.Spec.MinAvailable != 1 || svc.Spec.Run.Exec != "web" || cur.Labels["team"] != "dev" || cur.UID != o.UID || cur.Generation != 2 {
		t.Fatal("unexpected Service change", err)
	}
	for _, r := range s.store.Audit().Records {
		if r.Actor == "promoter/oncall" && r.Object == o.Ref() && r.Generation == 2 {
			return
		}
	}
	t.Fatal("missing audit actor")
}

func TestNamespaceDeploy(t *testing.T) {
	cfg := namespaceConfig()
	ns := cfg.Namespaces["blue"]
	ns.Deployers = []string{"release"}
	cfg.Namespaces["blue"] = ns
	s, follower, old := reviewedService(t, cfg)
	const base = "https://example.com"
	const manifest = "kind: Service\nname: web\nlabels: {team: release}\nspec: {run: {exec: next}}\n"
	prefix := fmt.Sprintf("blue/web/%d/%d/", old.UID, old.Version)
	scope := prefix + tokenHash(manifest)
	mint := func(actor, resource string) string {
		t.Helper()
		token, err := DeployToken(tok, actor, resource, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	token := mint("release", scope)
	post := func(resource, cred, body string, want int) {
		t.Helper()
		w := call(t, follower, "POST", base+DeployPath(resource), cred, []byte(body))
		if w.Code != want {
			t.Fatalf("HTTP %d want %d: %s", w.Code, want, w.Body)
		}
	}
	for _, bad := range []string{
		manifest + "---\n" + manifest,
		strings.Replace(manifest, "name: web", "name: api", 1),
		strings.Replace(manifest, "team:", "gitset:", 1),
		strings.Replace(manifest, "run:", "replicas: 4, run:", 1),
		strings.Replace(manifest, "run: {exec: next}", "minAvailable: 1, run: {exec: web}", 1),
		manifest + "#" + strings.Repeat("x", MaxDeployManifest-len(manifest)),
	} {
		resource := prefix + tokenHash(bad)
		post(resource, mint("release", resource), bad, 400)
	}
	post(scope, token, manifest+"\n", 400)
	post(prefix+tokenHash(manifest+"\n"), token, manifest+"\n", 401)
	if call(t, s, "POST", base+DeployPath(scope), token, "not-json").Code != 400 {
		t.Fatal("invalid envelope accepted")
	}
	post(scope, mint("oncall", scope), manifest, 403)
	other := strings.Replace(scope, "blue/", "red/", 1)
	post(other, token, manifest, 401)
	post(other, mint("release", other), manifest, 403)
	stale := fmt.Sprintf("blue/web/%d/%d/", old.UID+1, old.Version) + tokenHash(manifest)
	post(stale, mint("release", stale), manifest, 409)
	for _, path := range []string{"/v1/apply", "/v1/namespaces/blue/apply", DeployPath(scope) + "?dry=1"} {
		if call(t, s, "POST", base+path, token, manifest).Code != 401 {
			t.Fatal("unexpected access", path)
		}
	}
	post(scope, token, manifest, 200)
	post(scope, token, manifest, 409)
	cur := s.store.Get(spec.KindService, "web")
	svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](cur)
	if err != nil || svc.Spec.Run.Exec != "next" || cur.Labels["team"] != "release" || cur.UID != old.UID || cur.Generation != 2 {
		t.Fatal("unexpected deploy", err)
	}
	for _, r := range s.store.Audit().Records {
		if r.Actor == "promoter/release" && r.Object == old.Ref() && r.Generation == 2 {
			return
		}
	}
	t.Fatal("missing deploy audit")
}

func TestNamespaceEndpoints(t *testing.T) {
	cfg := namespaceConfig()
	q := cfg.Namespaces["blue"]
	q.MaxCPU = 300
	cfg.Namespaces["blue"] = q
	ss, _ := testServers(t, 3, "https", cfg)
	s, follower := leader(t, ss)
	const base = "https://example.com/v1/namespaces/blue"
	const web = "kind: Service\nname: web\nlabels: {team: a}\nspec:\n  run: {exec: web}\n  resources: {cpu: 150}\n"
	other := strings.Replace(web, "name: web", "name: other", 1)
	for _, body := range []string{web + "---\n" + other, web + "---\nkind: Config\nname: web\nspec: {data: {a: b}}\n", web + "  replicas: 3\n"} {
		for _, suffix := range []string{"?dry=1", ""} {
			if r := call(t, follower, "POST", base+"/apply"+suffix, tok, body); r.Code != 400 {
				t.Fatalf("unexpected apply: %d %s", r.Code, r.Body)
			}
		}
	}
	results(t, call(t, follower, "POST", base+"/apply?dry=1", tok, web))
	if len(s.list(spec.KindService)) != 0 {
		t.Fatal("partial or dry write")
	}
	results(t, call(t, follower, "POST", base+"/apply", tok, web))
	results(t, call(t, s, "POST", "/v1/apply", tok, other))
	for _, suffix := range []string{"", "?selector=team=a", "/web"} {
		r := call(t, s, "GET", base+"/objects/Service"+suffix, tok, nil)
		if r.Code != 200 || !strings.Contains(r.Body.String(), `"name":"web"`) || strings.Contains(r.Body.String(), `"name":"other"`) || r.Header().Get("X-Nothing-Index") == "" {
			t.Fatal(suffix, r.Code, r.Body)
		}
	}
	if r := call(t, s, "GET", base+"/objects/Service?selector=team=b", tok, nil); r.Code != 200 || strings.TrimSpace(r.Body.String()) != "[]" {
		t.Fatal(r.Code, r.Body)
	}
	for _, path := range []string{base + "/objects/Service/other", base + "/objects/Config", strings.Replace(base, "blue", "unknown", 1) + "/objects/Service", strings.Replace(base, "https:", "http:", 1) + "/objects/Service"} {
		for _, method := range []string{"GET", "HEAD"} {
			if r := call(t, s, method, path, tok, nil); r.Code != 404 && r.Code != 403 {
				t.Fatal(method, path, r.Code)
			}
		}
	}
}

func TestNamespaceReservations(t *testing.T) {
	for _, key := range []string{"cpu", "memory", "disk", "iops"} {
		t.Run(key, func(t *testing.T) {
			s := &Server{store: store.New(), cfg: namespaceConfig()}
			q := s.cfg.Namespaces["blue"]
			switch key {
			case "cpu":
				q.MaxCPU = 100
			case "memory":
				q.MaxMemory = 100
			case "disk":
				q.MaxDisk = 100
			case "iops":
				q.MaxIOPS = 100
			}
			s.cfg.Namespaces["blue"] = q
			put := func(name string, n, v int) store.Op {
				return store.Put(&spec.Object{Meta: spec.Meta{Kind: spec.KindService, Name: name}, Spec: []byte(fmt.Sprintf(`{"replicas":%d,"resources":{"%s":%d}}`, n, key, v))})
			}
			check := func(ok, atomic bool, ops ...store.Op) {
				t.Helper()
				_, err := s.quotaCheck(&store.Batch{Atomic: atomic, Ops: ops}, nil)
				if ok && err != nil || !ok && (!errors.Is(err, errQuota) || !strings.Contains(err.Error(), key)) {
					t.Fatal("want allowed", ok, "got", err)
				}
			}
			if err := guardWrite(s.store, put("web", 2, 40)); err != nil {
				t.Fatal(err)
			}
			check(true, true, put("api", 1, 20))
			check(false, true, put("api", 1, 21))
			check(false, true, put("web", 2, 51))
			check(false, true, put("api", 1, 0))
			check(true, true, put("api", 0, 0))
			for _, atomic := range []bool{false, true} {
				check(atomic, atomic, put("web", 2, 30), put("api", 1, 40))
			}
			if err := guardWrite(s.store, put("web", 2, 60)); err != nil {
				t.Fatal(err)
			}
			check(true, true, put("web", 2, 55))
			check(false, true, put("web", 2, 61))
		})
	}
	limits := budget{3, 1 << 62}
	if _, err := limits.desired(&spec.Object{Spec: []byte(`{"replicas":2,"resources":{"cpu":4611686018427387904}}`)}, true); !errors.Is(err, errQuota) {
		t.Fatal("reservation overflow", err)
	}
}
