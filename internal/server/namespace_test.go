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

func TestNamespaceScale(t *testing.T) {
	ss, _ := testServers(t, 3, "https", namespaceConfig())
	s, follower := leader(t, ss)
	const base = "https://example.com"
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
