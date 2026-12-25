package server

import (
	"errors"
	"testing"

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
