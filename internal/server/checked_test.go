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

func TestCheckedApplyReadSet(t *testing.T) {
	for _, name := range []string{"unchanged", "orphan", "noop"} {
		t.Run(name, func(t *testing.T) {
			ss, _ := cluster(t, 1)
			s, _ := leader(t, ss)
			const first = "kind: Config\nname: app\nlabels: {gitset: prod}\n"
			results(t, call(t, s, "POST", "/v1/apply", tok, first))
			cur := s.store.Get(spec.KindConfig, "app")
			objs, err := spec.ParseYAML([]byte(first + "---\nkind: Config\nname: second\nlabels: {gitset: prod}\n"))
			if err != nil {
				t.Fatal(err)
			}
			body := map[string]any{"objects": objs, "gitset": "prod", "expect": map[string]Match{"Config/app": {cur.UID, cur.Version}, "Config/second": {}}}
			if name == "noop" {
				body["objects"] = objs[:1]
				body["expect"] = map[string]Match{"Config/app": {cur.UID, cur.Version}}
			}
			s.beforeWrite = func() {
				s.beforeWrite = nil
				race := "kind: Config\nname: app\nlabels: {gitset: prod, new: label}\n"
				if name == "orphan" {
					race = "kind: Config\nname: third\nlabels: {gitset: prod}\n"
				}
				results(t, call(t, s, "POST", "/v1/apply", tok, race))
			}
			if r := call(t, s, "POST", "/v1/apply-checked", tok, body); r.Code != 409 || s.store.Get(spec.KindConfig, "second") != nil {
				t.Fatalf("stale write: %d", r.Code)
			}
		})
	}
}
func TestCheckedScaleReadSet(t *testing.T) {
	st, n, in := guardFixture(t, watchedService(), true, true)
	s := &Server{store: st}
	cur := st.Get(in.Kind, in.Name)
	members := map[string]Match{in.Name: {cur.UID, cur.Version}}
	read, err := s.checkMembers("web", members)
	if err != nil {
		t.Fatal(err)
	}
	n.Status.Ready = false
	if err := guardWrite(st, store.Put(n.Object())); err != nil {
		t.Fatal(err)
	}
	op := store.Put(st.Get(spec.KindService, "web"))
	op.IfRollout = read
	if err := st.CheckRollouts([]store.Op{op}); !errors.Is(err, store.ErrConflict) {
		t.Fatal("accepted stale node readiness", err)
	}
	if _, err := s.checkMembers("web", members); !errors.Is(err, store.ErrConflict) {
		t.Fatal("accepted unready service", err)
	}
}

func TestAutoscaleCanaryExclusion(t *testing.T) {
	cfg := Config{Namespaces: Namespaces{"blue": {Services: []string{"s", "preview"}, MaxReplicas: 6}}}
	ss, _ := testServers(t, 1, "https", cfg)
	s, _ := leader(t, ss)
	// The namespace quota check pins the entire Service index. Let both
	// status writes land before testing the more specific scale refusal.
	waitForStatus := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		for _, name := range []string{"s", "preview"} {
			for {
				index := s.store.KindIndex(spec.KindService)
				svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](s.store.Get(spec.KindService, name))
				if err != nil {
					t.Fatal(err)
				}
				if svc.Status.Generation == svc.Generation {
					break
				}
				if ctx.Err() != nil {
					t.Fatalf("waiting for %s status: %v", name, ctx.Err())
				}
				s.store.Wait(ctx, index, spec.KindService)
			}
		}
	}
	blocked := func(name, reason string) {
		t.Helper()
		cur := s.store.Get(spec.KindService, name)
		path := ScalePath(fmt.Sprintf("blue/%s/%d/%d/2", name, cur.UID, cur.Version))
		if r := call(t, s, "POST", "https://example.com"+path, tok, nil); r.Code != 409 || !strings.Contains(r.Body.String(), reason) {
			t.Fatalf("manual scale %s: %d %s", name, r.Code, r.Body)
		}
	}
	const primary = svc + "  ready: {http: /healthz}\n"
	const scaled = primary + "  autoscale: {min: 1, max: 4, schedules: [{min: 2, cron: '@daily'}]}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, scaled+"---\n"+strings.Replace(primary, "name: s", "name: preview", 1)))
	waitForStatus()
	blocked("s", "remove autoscale")
	if r := call(t, s, "POST", "/v1/apply", tok, stagedRoute); r.Code != 400 || !strings.Contains(r.Body.String(), "remove autoscale") {
		t.Fatalf("armed canary: %d %s", r.Code, r.Body)
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, primary))
	waitForStatus()
	results(t, call(t, s, "POST", "/v1/apply", tok, stagedRoute))
	for _, name := range []string{"s", "preview"} {
		blocked(name, "cannot scale a canary pair")
		cur := s.store.Get(spec.KindService, name)
		objs, err := spec.ParseYAML([]byte(strings.Replace(primary, "name: s", "name: "+name, 1) + "  replicas: 2\n"))
		if err != nil {
			t.Fatal(err)
		}
		body := map[string]any{"objects": objs, "expect": map[string]Match{cur.Ref(): {cur.UID, cur.Version}}, "members": map[string]Match{name + "-1": {1, 1}}}
		if r := call(t, s, "POST", "/v1/apply-checked", tok, body); r.Code != 409 || !strings.Contains(r.Body.String(), "cannot scale a canary pair") {
			t.Fatalf("%s: %d %s", name, r.Code, r.Body)
		}
	}
}

func TestCheckedApply(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	const path = "/v1/apply-checked"
	const first = "kind: Config\nname: app\nlabels: {team: blue}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, first))
	cur := s.store.Get(spec.KindConfig, "app")
	objs, err := spec.ParseYAML([]byte("kind: Config\nname: app\nlabels: {team: red}\n---\nkind: Config\nname: another\n"))
	if err != nil {
		t.Fatal(err)
	}
	expect := map[string]Match{"Config/app": {cur.UID, cur.Version}}
	body := map[string]any{"objects": objs, "expect": expect}
	post := func(want int) {
		t.Helper()
		if r := call(t, s, "POST", path, tok, body); r.Code != want {
			t.Fatalf("code %d, want %d: %s", r.Code, want, r.Body)
		}
	}
	post(400)
	expect["Config/another"] = Match{}
	expect["Config/app"] = Match{cur.UID + 1, cur.Version}
	post(409)
	expect["Config/app"] = Match{cur.UID, cur.Version}
	body["member"] = map[string]Match{}
	post(400)
	delete(body, "member")
	results(t, call(t, s, "POST", path+"?dry=1", tok, body))
	s.beforeWrite = func() {
		s.beforeWrite = nil
		results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Config\nname: app\nlabels: {team: green}\n"))
	}
	post(409)
	cur = s.store.Get(spec.KindConfig, "app")
	if cur.Labels["team"] != "green" || s.store.Get(spec.KindConfig, "another") != nil {
		t.Fatal("partial or stale write")
	}
	expect["Config/app"] = Match{cur.UID, cur.Version}
	post(200)
	post(409)
}

func TestGitSync(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	const path = "/v1/apply-checked"
	const config = "kind: Config\nname: app\nlabels: {gitset: prod}\nspec: {data: {version: old}}\n"
	results(t, call(t, s, "POST", "/v1/apply", tok, config))
	get := func() *spec.Object { return s.store.Get(spec.KindConfig, "app") }
	old := get()
	objs, err := spec.ParseYAML([]byte(config))
	if err != nil {
		t.Fatal(err)
	}
	expect := map[string]Match{}
	pin := func() { cur := get(); expect[cur.Ref()] = Match{cur.UID, cur.Version} }
	pin()
	id := strings.Repeat("a", 40)
	body := map[string]any{"objects": objs, "expect": expect, "gitset": "prod"}
	post := func(want int) {
		t.Helper()
		if r := call(t, s, "POST", path, tok, body); r.Code != want {
			t.Fatalf("got %d, want %d: %s", r.Code, want, r.Body)
		}
	}
	body["gitResume"] = true
	post(400)
	delete(body, "gitResume")
	for _, bad := range []string{"abc", strings.Repeat("z", 40), strings.Repeat("A", 64)} {
		body["gitCommit"] = bad
		post(400)
	}
	body["gitCommit"] = id
	delete(body, "gitset")
	post(400)
	body["gitset"] = "prod"
	dry := func() ApplyResult { return results(t, call(t, s, "POST", path+"?dry=1", tok, body))[0] }
	if r := dry(); !r.SourceOnly || r.Generation != old.Generation || get().Version != old.Version {
		t.Fatal(r)
	}
	post(200)
	cur := get()
	if cur.GitCommit != id || cur.Generation != old.Generation || len(cur.History) != 0 || cur.Version == old.Version {
		t.Fatal(cur.Meta)
	}
	pin()
	if r := dry(); r.Action != "unchanged" || r.SourceOnly {
		t.Fatal(r)
	}
	objs, err = spec.ParseYAML([]byte(strings.Replace(config, "old", "new", 1)))
	if err != nil {
		t.Fatal(err)
	}
	body["objects"], body["gitCommit"] = objs, strings.Repeat("b", 64)
	post(200)
	pin()
	if get().Generation != 2 || get().GitCommit != body["gitCommit"] {
		t.Fatal(get().Meta)
	}
	if r := call(t, s, "POST", "/v1/objects/Config/app/rollback", tok, nil); r.Code != 200 {
		t.Fatal(r.Code)
	}
	post(409) // stale comparison
	pin()
	if r := dry(); !r.GitHold || r.Action != "changed" || get().GitCommit != "" {
		t.Fatal(r)
	}
	// A hold survives snapshots and live edits. Even an older Git client
	// cannot reconcile unrelated objects in this set over the rollback.
	data, err := s.store.Snapshot()
	restored := store.New()
	if err != nil || restored.Restore(data) != nil || !restored.Get(spec.KindConfig, "app").GitHold {
		t.Fatal("lost hold on restore")
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, strings.Replace(config, "old", "live", 1)))
	pin()
	expect["Config/extra"] = Match{}
	body["objects"] = append(objs, &spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "extra", Labels: map[string]string{"gitset": "prod"}}, Spec: objs[0].Spec})
	delete(body, "gitCommit")
	post(409)
	body["gitCommit"] = id
	post(409)
	if s.store.Get(spec.KindConfig, "extra") != nil || !get().GitHold {
		t.Fatal("partial write or hold lost")
	}
	body["gitResume"] = true
	post(200)
	if get().GitHold || get().GitCommit != id || s.store.Get(spec.KindConfig, "extra") == nil {
		t.Fatal("resume failed")
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, config))
	if get().GitCommit != "" {
		t.Fatal("live change still attributed to Git")
	}
}
