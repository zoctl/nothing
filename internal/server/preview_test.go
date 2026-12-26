package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func previewFixture(t *testing.T) (PreviewRequest, PreviewPlan) {
	t.Helper()
	p := PreviewRequest{App: "web", PR: 42, Domain: "preview.example.com", TTL: spec.Duration(time.Hour), Image: "registry.example.com/team/web@sha256:" + strings.Repeat("ab", 32)}
	plan, err := p.Plan()
	if err != nil {
		t.Fatal(err)
	}
	p.Approval = plan.Approval
	return p, plan
}

func TestPreviewPlan(t *testing.T) {
	p, plan := previewFixture(t)
	if plan.Service.Name != "pr-42-web-abababababab" || plan.Route.Name != plan.Service.Name || !hex256(plan.Approval) {
		t.Fatal(plan)
	}
	for _, change := range []func(*PreviewRequest){
		func(p *PreviewRequest) { p.PR = 0 }, func(p *PreviewRequest) { p.PR = 1000000000 },
		func(p *PreviewRequest) { p.App = "*" }, func(p *PreviewRequest) { p.Domain = "*.example.com" }, func(p *PreviewRequest) { p.Domain = "example.com." },
		func(p *PreviewRequest) { p.TTL = spec.Duration(time.Minute - 1) }, func(p *PreviewRequest) { p.TTL = spec.Duration(24*time.Hour + 1) },
		func(p *PreviewRequest) { p.Image = "registry.example.com/app:latest" }, func(p *PreviewRequest) { p.Image = "--user=0/" + p.Image },
		func(p *PreviewRequest) { p.Image = strings.Replace(p.Image, "team/", "../", 1) }, func(p *PreviewRequest) { p.Image += "\n" },
	} {
		q := p
		change(&q)
		if _, err := q.Plan(); err == nil {
			t.Errorf("accepted %+v", q)
		}
	}
	for _, d := range []time.Duration{time.Minute, 24 * time.Hour} {
		p.TTL = spec.Duration(d)
		if changed, err := p.Plan(); err != nil || changed.Approval == plan.Approval {
			t.Fatal("lifetime not in plan", err)
		}
	}
}

func TestPreviewGrant(t *testing.T) {
	const policy = "role release preview/web preview/other\n" + opsBinding
	file := t.TempDir() + "/roles"
	replaceWorkerKeys(t, file, policy)
	ss, _ := testServers(t, 3, "https", Config{Audit: true, OperatorRolesFile: file})
	s, f := leader(t, ss)
	p, plan := previewFixture(t)
	scope := "preview/web/" + p.Approval
	cred, err := PushToken(tok, "ops", scope, time.Hour)
	if err != nil || CanMint(cred) || PushWorkflow(cred) != "" {
		t.Fatal("invalid credential", err)
	}
	const base = "https://example.com"
	const path = base + PreviewPath
	post := func(url, token string, body any, want int) {
		t.Helper()
		if w := call(t, f, "POST", url, token, body); w.Code != want {
			t.Fatal(w.Code, want)
		}
	}
	for _, url := range []string{PreviewPath, path + "?dry=1", base + ClosePreviewPath, base + pushPath("web"), base + "/v1/apply"} {
		post(url, cred, p, 401)
	}
	other, err := PushToken(tok, "ops", "preview/other/"+p.Approval, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	post(path, other, p, 403)
	changed := p
	changed.PR++
	newPlan, err := changed.Plan()
	if err != nil {
		t.Fatal(err)
	}
	changed.Approval = newPlan.Approval
	post(path, cred, changed, 403)
	for _, digest := range []string{p.Approval, changed.Approval} {
		access, err := AccessPath("preview", "preview/web/"+digest)
		if err != nil {
			t.Fatal(err)
		}
		w := call(t, f, "GET", base+access, cred, nil)
		if w.Code != 200 || strings.Contains(w.Body.String(), "true") != (digest == p.Approval) {
			t.Fatal("incorrect preview access")
		}
	}
	revoke := s.Authenticated(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		replaceWorkerKeys(t, file, policy+"revoke "+tokenHash(cred)+"\n")
		s.handleCreatePreview(w, r)
	}))
	if w := serve(revoke, "POST", path, cred, p); w.Code != 409 {
		t.Fatal("accepted revoked plan", w.Code)
	}
	post(path, cred, p, 401)
	replaceWorkerKeys(t, file, policy)
	post(path, cred, p, 200)
	for _, e := range s.store.Audit().Records {
		if e.Object == plan.Service.Ref() && e.Actor == "push/ops" {
			return
		}
	}
	t.Fatal("missing preview actor")
}

func TestPreviewCreate(t *testing.T) {
	const id = "s1:4650"
	s, err := New(Config{ID: id, Peers: []string{id}, Dir: t.TempDir(), Token: tok, Scheme: "https", HTTP: &http.Client{Transport: &mem{}}, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	leader(t, map[string]*Server{id: s})
	p, plan := previewFixture(t)
	const path = "https://example.com" + PreviewPath
	unapproved := p
	unapproved.Approval = ""
	changed := p
	changed.Domain = "another.example.com"
	for _, tc := range []struct {
		path, auth string
		body       any
		code       int
	}{
		{PreviewPath, tok, p, 403}, {path, RunToken(tok, "build"), p, 401}, {path, tok, unapproved, 400}, {path, tok, changed, 400}, {path + "?dry=1", tok, p, 400},
		{path, tok, strings.Repeat(" ", 4097) + "{}", 400},
	} {
		if w := call(t, s, "POST", tc.path, tc.auth, tc.body); w.Code != tc.code {
			t.Fatalf("got %d want %d: %s", w.Code, tc.code, w.Body)
		}
	}
	w := call(t, s, "POST", path, tok, p)
	var got PreviewCreated
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.UID == 0 || got.Name != plan.Service.Name || got.Approval != p.Approval {
		t.Fatal(w.Code, w.Body)
	}
	for _, kind := range []string{spec.KindService, spec.KindRoute} {
		o := s.store.Get(kind, got.Name)
		if o == nil || o.UID != got.UID || !o.PreviewUntil.Equal(got.Until) || got.Until.Sub(o.Created) > time.Hour || got.Until.Sub(o.Created) < 59*time.Minute {
			t.Fatal(kind, "wrong identity or expiry")
		}
	}
	if w := call(t, s, "POST", path, tok, p); w.Code != 409 {
		t.Fatal("accepted replay", w.Code)
	}
	if w := call(t, s, "POST", "/v1/apply", tok, strings.Replace(svc, "name: s", "name: "+got.Name, 1)); w.Code != 409 {
		t.Fatal("overwrote temporary service", w.Code)
	}
	if w := call(t, s, "POST", "/v1/apply", tok, strings.Replace(svc, "kind: Service", "kind: Service\npreviewUntil: 2030-01-01T00:00:00Z", 1)); w.Code != 400 {
		t.Fatal("accepted user expiry", w.Code)
	}
}

func TestPreviewClose(t *testing.T) {
	ss, _ := clusterWithScheme(t, 3, "https")
	s, f := leader(t, ss)
	p, _ := previewFixture(t)
	const path = "https://example.com" + ClosePreviewPath
	create := func() PreviewLifetime {
		t.Helper()
		w := call(t, s, "POST", "https://example.com"+PreviewPath, tok, p)
		var got PreviewCreated
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil {
			t.Fatal("create", w.Code)
		}
		return PreviewLifetime{Name: got.Name, UID: got.UID, Until: got.Until}
	}
	first := create()
	changed := first
	changed.Until = changed.Until.Add(time.Nanosecond)
	for _, tc := range []struct {
		path, auth string
		body       any
		code       int
	}{
		{ClosePreviewPath, tok, first, 403}, {path, RunToken(tok, "build"), first, 401}, {path + "?dry=1", tok, first, 400},
		{path, tok, PreviewLifetime{Name: first.Name, UID: first.UID}, 400}, {path, tok, changed, 409},
		{path, tok, strings.Repeat(" ", 4097) + "{}", 400},
	} {
		if w := call(t, s, "POST", tc.path, tc.auth, tc.body); w.Code != tc.code {
			t.Fatalf("got %d want %d", w.Code, tc.code)
		}
	}
	w := call(t, f, "POST", path, tok, first)
	var out PreviewClosed
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || !out.Closed || out.PreviewLifetime != first || strings.Contains(w.Body.String(), p.Image) {
		t.Fatal("close through follower", w.Code)
	}
	second := create()
	changed = second
	changed.UID = first.UID
	for _, stale := range []PreviewLifetime{first, changed} {
		if w := call(t, s, "POST", path, tok, stale); w.Code != 409 {
			t.Fatal("accepted old receipt", w.Code)
		}
	}
	if _, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Delete(spec.KindRoute, second.Name)}}); err != nil {
		t.Fatal(err)
	}
	if w := call(t, s, "POST", path, tok, second); w.Code != 409 || s.store.Get(spec.KindService, second.Name) == nil {
		t.Fatal("closed a partial pair", w.Code)
	}
}

func TestPreviewClosePlacementRace(t *testing.T) {
	p, plan := previewFixture(t)
	now := time.Now().UTC()
	s := &Server{store: store.New()}
	b, err := s.createPreview(plan, now)
	if err != nil || guardWrite(s.store, b.Ops...) != nil {
		t.Fatal("create", err)
	}
	n := spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "builder", Labels: map[string]string{"preview": p.App}}, Status: spec.NodeStatus{Ready: true, Runtimes: []string{spec.RuntimeContainerd}, CPU: 1000, Memory: 512}}
	if err := guardWrite(s.store, store.Put(n.Object())); err != nil {
		t.Fatal(err)
	}
	closePlan := func() *store.Batch {
		v, _ := ctrl.Load(s.store)
		return v.ClosePreview(plan.Service.Name, 1, now.Add(p.TTL.D()))
	}
	before := closePlan()
	v, _ := ctrl.Load(s.store)
	v.Now = now
	v.Seen = map[string]time.Time{n.Name: now}
	ops := controllerOps(v)
	if before == nil || len(v.Instances) != 1 || s.checkPlacement(v) != nil {
		t.Fatal("placement")
	}
	data, err := s.store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if err := guardWrite(s.store, before.Ops...); err != nil || !errors.Is(s.checkPlacement(v), store.ErrConflict) {
		t.Fatal("stale placement after close", err)
	}
	s.store = store.New()
	if err := s.store.Restore(data); err != nil {
		t.Fatal(err)
	}
	if err := guardWrite(s.store, ops...); err != nil || !errors.Is(s.store.CheckRollouts(before.Ops), store.ErrConflict) {
		t.Fatal("missed concurrent placement", err)
	}
	close := closePlan()
	if close == nil || !close.Atomic || len(close.Ops) != 3 {
		t.Fatal("missing atomic stop")
	}
	ins, _ := s.store.List(spec.KindInstance, nil)
	if err := guardWrite(s.store, store.Status(spec.KindInstance, ins[0].Name, json.RawMessage(`{"phase":"running"}`))); err != nil {
		t.Fatal(err)
	}
	if err, _ := s.store.Apply(s.store.Index()+1, store.Encode(close)).(error); !errors.Is(err, store.ErrConflict) || s.store.Get(spec.KindRoute, plan.Route.Name) == nil || s.store.Get(spec.KindService, plan.Service.Name) == nil {
		t.Fatal("partial close after report", err)
	}
	if _, ok := s.store.Apply(s.store.Index()+1, store.Encode(closePlan())).(*store.Result); !ok {
		t.Fatal("close")
	}
	after, _ := ctrl.Load(s.store)
	in := after.Instances[ins[0].Name]
	if len(after.Services) != 0 || len(after.Routes) != 0 || in == nil || in.Spec.Desired != spec.DesiredStop || in.Status.Phase != spec.PhaseRunning {
		t.Fatal("close lost status or failed to stop")
	}
}

func TestPreviewConflicts(t *testing.T) {
	_, plan := previewFixture(t)
	for _, which := range []string{"service", "route", "host", "backend", "canary", "instance"} {
		t.Run(which, func(t *testing.T) {
			s := &Server{store: store.New()}
			b, err := s.createPreview(plan, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			rt := spec.Route{Meta: spec.Meta{Kind: spec.KindRoute, Name: "other"}, Spec: spec.RouteSpec{Host: "other.example.com", Service: "other"}}
			var existing *spec.Object
			switch which {
			case "service":
				existing = plan.Service
			case "route":
				rt.Name = plan.Route.Name
			case "host":
				rt.Spec.Host = plan.Service.Name + ".preview.example.com"
				rt.Spec.Path = "/unrelated"
			case "backend":
				rt.Spec.Service = plan.Service.Name
			case "canary":
				rt.Spec.CanaryService = plan.Service.Name
				rt.Spec.CanaryPercent = 5
			case "instance":
				existing = (&spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "leftover", Owner: plan.Service.Ref()}}).Object()
			}
			if existing == nil {
				existing = rt.Object()
			}
			if err := guardWrite(s.store, store.Put(existing)); err != nil {
				t.Fatal(err)
			}
			err = b.BeforeAppend()
			if err == nil {
				err = s.store.CheckRollouts(b.Ops)
			}
			if err == nil {
				err, _ = s.store.Apply(2, store.Encode(b)).(error)
			}
			if !errors.Is(err, store.ErrConflict) {
				t.Fatal("missed collision", err)
			}
			if which == "host" || which == "backend" || which == "canary" {
				if _, err = s.createPreview(plan, time.Now()); !errors.Is(err, store.ErrConflict) {
					t.Fatal("missed existing reference", err)
				}
			}
			if which != "service" && s.store.Get(spec.KindService, plan.Service.Name) != nil || which != "route" && s.store.Get(spec.KindRoute, plan.Route.Name) != nil {
				t.Fatal("partial create")
			}
		})
	}
}

func TestPreviewExpiry(t *testing.T) {
	p, plan := previewFixture(t)
	s := &Server{store: store.New()}
	now := time.Unix(100, 0).UTC()
	until := now.Add(p.TTL.D())
	b, err := s.createPreview(plan, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := s.store.Apply(1, store.Encode(b)).(*store.Result); !ok {
		t.Fatal("create")
	}
	n := spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "builder", Labels: map[string]string{"preview": p.App}}, Status: spec.NodeStatus{Ready: true, Runtimes: []string{spec.RuntimeContainerd}, CPU: 1000, Memory: 512}}
	if err := guardWrite(s.store, store.Put(n.Object())); err != nil {
		t.Fatal(err)
	}
	var cache ctrl.Cache
	tick := func(at time.Time) *store.Batch {
		t.Helper()
		v, errs := cache.Load(s.store)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		v.Now = at
		v.Seen = map[string]time.Time{n.Name: at}
		ops := controllerOps(v)
		return &store.Batch{Atomic: v.Atomic, Ops: ops, Time: at}
	}
	commit := func(b *store.Batch) error {
		v := s.store.Apply(s.store.Index()+1, store.Encode(b))
		if err, ok := v.(error); ok {
			return err
		}
		return v.(*store.Result).Err()
	}
	if err := commit(tick(until.Add(-1))); err != nil {
		t.Fatal(err)
	}
	ins, _ := s.store.List(spec.KindInstance, nil)
	if len(ins) != 1 || ins[0].Owner != plan.Service.Ref() {
		t.Fatal("placement")
	}
	var placed spec.InstanceSpec
	if json.Unmarshal(ins[0].Spec, &placed) != nil || placed.PreviewUID != 1 || placed.Template.Run.Image != p.Image || placed.Template.Placement.Nodes["preview"] != p.App || placed.Template.Run.Env["PORT"] != "${port.http}" || placed.Ports["http"] == 0 {
		t.Fatal("wrong preview assignment")
	}
	data, err := s.store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	s.store = store.New()
	if err := s.store.Restore(data); err != nil {
		t.Fatal(err)
	}
	stale := tick(until)
	if !stale.Atomic || len(stale.Ops) != 3 {
		t.Fatal("expected two deletes and a stop", stale.Ops)
	}
	// A report between planning and commit must not split up cleanup.
	if err := guardWrite(s.store, store.Status(spec.KindInstance, ins[0].Name, json.RawMessage(`{"phase":"running"}`))); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(commit(stale), store.ErrConflict) || s.store.Get(spec.KindService, plan.Service.Name) == nil || s.store.Get(spec.KindRoute, plan.Route.Name) == nil {
		t.Fatal("partial expiry")
	}
	if err := commit(tick(until)); err != nil {
		t.Fatal(err)
	}
	v, errs := ctrl.Load(s.store)
	if len(errs) > 0 || len(v.Routes) != 0 || len(v.Services) != 0 || len(v.Instances) != 1 || v.Instances[ins[0].Name].Spec.Desired != spec.DesiredStop {
		t.Fatal("expiry", errs)
	}
	if err := guardWrite(s.store, store.Put(plan.Service), store.Put(plan.Route)); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(commit(stale), store.ErrConflict) {
		t.Fatal("stale expiry accepted")
	}
	if err := commit(tick(until.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if s.store.Get(spec.KindService, plan.Service.Name) == nil || s.store.Get(spec.KindRoute, plan.Route.Name) == nil {
		t.Fatal("labels alone triggered expiry")
	}
}
