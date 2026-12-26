package server

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestRepositoryMatchValidation(t *testing.T) {
	const pin = `"repository":{"uid":1,"version":2}`
	const set = `"gitset":"prod"`
	commit := `"gitCommit":"` + strings.Repeat("a", 40) + `"`
	for _, fields := range []string{
		pin + `,` + set,
		pin + `,` + commit,
		pin + `,` + set + `,"gitCommit":"abc"`,
		pin + `,` + set + `,` + commit + `,"members":{}`,
		`"repository":{"uid":1},` + set + `,` + commit,
		`"repository":{"version":2},` + set + `,` + commit,
	} {
		body := `{"objects":[{"kind":"Config","name":"app"}],"expect":{"Config/app":{}},` + fields + `}`
		r := httptest.NewRequest("POST", "/v1/apply-checked?dry=1", strings.NewReader(body))
		w := httptest.NewRecorder()
		new(Server).handleApply(w, r)
		if w.Code != 400 {
			t.Errorf("%s: got %d, want 400", fields, w.Code)
		}
	}
}

func TestRepositoryGuard(t *testing.T) {
	s := &Server{store: store.New()}
	put := func(raw string) *Match {
		t.Helper()
		const base = `{"interval":"1m","url":"https://example.org/infra","path":"manifests","branch":"main",`
		o := &spec.Object{Meta: spec.Meta{Kind: spec.KindRepository, Name: "prod"}, Spec: []byte(base + strings.TrimPrefix(raw, "{"))}
		if err := guardWrite(s.store, store.Put(o)); err != nil {
			t.Fatal(err)
		}
		cur := s.store.Get(spec.KindRepository, "prod")
		return &Match{cur.UID, cur.Version}
	}
	check := func(match *Match, commit string, dry, allow bool) {
		t.Helper()
		err := s.checkRepository("prod", match, commit, dry)
		if allow && err != nil || !allow && !errors.Is(err, store.ErrConflict) {
			t.Fatalf("match=%v commit=%q dry=%v allow=%v: %v", match, commit, dry, allow, err)
		}
	}
	id := strings.Repeat("a", 40)
	check(nil, "", false, true)
	check(nil, id, false, true)
	report := put(`{"mode":"report"}`)
	check(nil, "", false, false)
	check(nil, id, false, false)
	check(nil, "", true, true)
	check(nil, id, true, true)
	check(report, id, true, true)
	check(report, id, false, false)

	approval := put(`{"mode":"approval"}`)
	check(report, id, true, false)
	check(report, id, false, false)
	check(approval, id, false, true)
	if err := guardWrite(s.store, store.Delete(spec.KindRepository, "prod")); err != nil {
		t.Fatal(err)
	}
	check(approval, id, false, false)
	check(approval, id, true, false)
	sync := put(`{"mode":"sync","approvedCommit":"` + id + `"}`)
	check(approval, id, false, false)
	check(&Match{approval.UID, sync.Version}, id, false, false)
	check(sync, id, false, true)
	other := strings.Repeat("b", 64)
	check(sync, other, true, true)
	check(sync, other, false, false)
	check(put(`{"mode":"sync"}`), id, false, false)
	check(put(`{"mode":"unknown"}`), id, false, false)
	check(put(`{"mode":1}`), id, false, false)
}

func TestRepositorySync(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	const policy = `kind: Repository
name: prod
spec:
  url: ssh://git@example.org/infra
  branch: main
  path: manifests/
  interval: 1m
  mode: `
	set := func(mode string) Match {
		results(t, call(t, s, "POST", "/v1/apply", tok, policy+mode+"\n"))
		cur := s.store.Get(spec.KindRepository, "prod")
		return Match{cur.UID, cur.Version}
	}
	objs, err := spec.ParseYAML([]byte("kind: Config\nname: app\nlabels: {gitset: prod}\n"))
	if err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("a", 40)
	body := map[string]any{"gitCommit": id, "gitset": "prod", "objects": objs, "expect": map[string]Match{"Config/app": {}}}
	post := func(query string, want int) {
		t.Helper()
		r := call(t, s, "POST", "/v1/apply-checked"+query, tok, body)
		if r.Code != want {
			t.Fatalf("got %d, want %d: %s", r.Code, want, r.Body)
		}
	}
	report := set("report")
	post("", 409)
	body["repository"] = report
	post("?dry=1", 200)
	post("", 409)
	approval := set("approval")
	body["repository"] = approval
	if cur := s.store.Get(spec.KindRepository, "prod"); len(cur.History) != 1 || cur.History[0].Generation != 1 {
		t.Fatal("missing policy revision")
	}
	post("?dry=1", 200)
	s.beforeWrite = func() { s.beforeWrite = nil; set("report") }
	post("", 409)
	if s.store.Get(spec.KindConfig, "app") != nil {
		t.Fatal("committed after approval was revoked")
	}
	body["repository"] = set("sync\n  approvedCommit: " + id)
	body["gitCommit"] = strings.Repeat("b", 40)
	post("?dry=1", 200)
	post("", 409)
	body["gitCommit"] = id
	post("", 200)
	if o := s.store.Get(spec.KindConfig, "app"); o == nil || o.GitCommit != id {
		t.Fatal("approved sync missing")
	}
}
