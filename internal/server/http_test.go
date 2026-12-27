package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func svcRun(secs string) string { return strings.Replace(svc, "60", secs, 1) }

func runOf(t *testing.T, s *Server) string {
	t.Helper()
	o := s.Store().Get(spec.KindService, "s")
	sv, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
	if err != nil {
		t.Fatal(err)
	}
	return sv.Spec.Run.Exec
}

// Rolling back with no generation goes to the spec before this one, not
// to the oldest one kept.
func TestRollbackGoesOneBack(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	for _, secs := range []string{"61", "62", "63"} {
		results(t, call(t, s, "POST", "/v1/apply", tok, svcRun(secs)))
	}
	if rec := call(t, s, "POST", "/v1/objects/Service/s/rollback", tok, nil); rec.Code != 200 {
		t.Fatalf("rollback: %d %s", rec.Code, rec.Body)
	}
	if got := runOf(t, s); got != "sleep 62" {
		t.Fatalf("rolled back to %q, want sleep 62", got)
	}
	if rec := call(t, s, "POST", "/v1/objects/Service/s/rollback?generation=1", tok, nil); rec.Code != 200 {
		t.Fatalf("rollback to 1: %d %s", rec.Code, rec.Body)
	}
	if got := runOf(t, s); got != "sleep 61" {
		t.Fatalf("rolled back to %q, want sleep 61", got)
	}
	if rec := call(t, s, "POST", "/v1/objects/Service/s/rollback?generation=99", tok, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("rollback to a generation that isn't kept: %d", rec.Code)
	}
}

func TestRollbackDoesNotUndoConcurrentRollback(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	for _, secs := range []string{"61", "62"} {
		results(t, call(t, s, "POST", "/v1/apply", tok, svcRun(secs)))
	}
	labels := "labels: {team: blue}\n" + svcRun("62")
	rs := results(t, call(t, s, "POST", "/v1/apply", tok, labels))
	if rs[0].Generation != 2 || rs[0].Action != "changed" {
		t.Fatal(rs)
	}
	const path = "/v1/objects/Service/s/rollback"
	s.beforeWrite = func() {
		s.beforeWrite = nil
		results(t, call(t, s, "POST", path, tok, nil))
	}
	if r := call(t, s, "POST", path, tok, nil); r.Code != http.StatusConflict || runOf(t, s) != "sleep 61" {
		t.Fatalf("concurrent rollback: %d, %s", r.Code, runOf(t, s))
	}
}

func TestReviewedRollback(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	const base = "/v1/objects/Config/app"
	get := func() *spec.Object { return s.Store().Get(spec.KindConfig, "app") }
	apply := func(value, label string) {
		doc := fmt.Sprintf("kind: Config\nname: app\nlabels: {gitset: prod, team: %s}\nspec: {data: {version: %s}}\n", label, value)
		results(t, call(t, s, "POST", "/v1/apply", tok, doc))
	}
	path := func(o *spec.Object, g int) string {
		return fmt.Sprintf("%s/restore/%d/%d/%d", base, o.UID, o.Version, g)
	}
	post := func(p string, code int) {
		t.Helper()
		if r := call(t, s, "POST", p, tok, nil); r.Code != code {
			t.Fatalf("%s: got %d, want %d", p, r.Code, code)
		}
	}
	apply("old", "blue")
	apply("new", "blue")
	first := get()
	post(path(first, 0), 400)
	post(path(first, 1)+"?generation=2", 400)
	post(path(first, 9), 404)
	post("/v1/objects/Secret/app/restore/1/2/1", 400)
	if call(t, s, "DELETE", base, tok, nil).Code != 200 {
		t.Fatal("delete failed")
	}
	apply("other", "blue")
	apply("replacement", "blue")
	second := get()
	post(path(first, 1), 409)
	post(fmt.Sprintf("%s/restore/%d/%d/1", base, first.UID, second.Version), 409)
	// A labels-only race keeps the generation but invalidates the review,
	// including when applyFresh retries after planning the rollback.
	s.beforeWrite = func() {
		s.beforeWrite = nil
		apply("replacement", "red")
	}
	post(path(second, 1), 409)
	cur := get()
	if cur.Generation != 2 || cur.Version == second.Version || !bytes.Equal(cur.Spec, second.Spec) {
		t.Fatal("review applied over a race")
	}
	post(path(cur, 1), 200)
	post(path(cur, 1), 409)
	got := get()
	if got.Generation != 3 || !got.GitHold || got.Labels["team"] != "red" || !bytes.Equal(got.Spec, cur.History[0].Spec) {
		t.Fatal("wrong spec or metadata after restore")
	}
	post(path(got, 1), 409) // same spec, not a new deployment
	events, _ := s.Store().ClusterEvents()
	count := 0
	for _, e := range events {
		if e.Type == "manualRollback" {
			count++
			if e.UID != got.UID || e.Generation != 3 || e.Index != got.Version {
				t.Fatal("wrong rollback event", e)
			}
		}
	}
	if count != 1 {
		t.Fatalf("got %d rollback events", count)
	}
}

func TestGuardedRollback(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	for _, secs := range []string{"61", "62"} {
		results(t, call(t, s, "POST", "/v1/apply", tok, svcRun(secs)))
	}
	uid := s.Store().Get(spec.KindService, "s").UID
	post := func(id, g uint64) int {
		return call(t, s, "POST", fmt.Sprintf("/v1/objects/Service/s/rollback/%d/%d", id, g), tok, nil).Code
	}
	if post(uid+1, 2) != 409 || post(uid, 1) != 409 {
		t.Fatal("accepted stale guard")
	}
	deadline := time.Now().Add(4 * time.Second)
	for post(uid, 2) != 200 {
		if time.Now().After(deadline) {
			t.Fatal("no guarded rollback")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if post(uid, 2) != 409 || runOf(t, s) != "sleep 61" {
		t.Fatal("rollback repeated or wrong spec")
	}
}

func TestDeleteMissingIsNotFound(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	if rec := call(t, s, "DELETE", "/v1/objects/Service/nope", tok, nil); rec.Code != http.StatusNotFound {
		t.Fatalf("deleting what isn't there: %d %s", rec.Code, rec.Body)
	}
}

func TestApplyWorkflowVariants(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	const doc = `kind: Workflow
variants: {build: {}, check: {mode: check}}
spec:
  inputs: {mode: build}
  jobs: {run: {run: {exec: make, args: ["${inputs.mode}"]}}}
`
	for _, bad := range []struct{ query, body string }{
		{"?generation=0", doc},
		{"", doc + "---\n" + doc},
		{"", strings.Replace(doc, "mode: check", "typo: check", 1)},
	} {
		if rec := call(t, s, "POST", "/v1/apply"+bad.query, tok, bad.body); rec.Code != http.StatusBadRequest {
			t.Fatalf("invalid apply: %d %s", rec.Code, rec.Body)
		}
	}
	if rs := results(t, call(t, s, "POST", "/v1/apply?dry=1", tok, doc)); len(rs) != 2 {
		t.Fatal(rs)
	}
	if s.Store().Get(spec.KindWorkflow, "build") != nil || s.Store().Get(spec.KindWorkflow, "check") != nil {
		t.Fatal("invalid apply or preview wrote a Workflow")
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, doc))
	for _, name := range []string{"build", "check"} {
		o := s.Store().Get(spec.KindWorkflow, name)
		if o == nil || !bytes.Contains(o.Spec, []byte(`"mode":"`+name+`"`)) || bytes.Contains(o.Spec, []byte(`"variants"`)) {
			t.Fatalf("expected an independent Workflow/%s", name)
		}
	}
}

// One apply can't hold the same object twice: the second would be based on
// what the first replaced.
func TestApplyRefusesDuplicates(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	rec := call(t, s, "POST", "/v1/apply", tok, svcRun("61")+"---\n"+svcRun("62"))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "twice") {
		t.Fatalf("duplicate: %d %s", rec.Code, rec.Body)
	}
	if s.Store().Get(spec.KindService, "s") != nil {
		t.Fatal("a refused apply wrote")
	}
}

// A body past the limit is refused whole, never applied cut short.
func TestApplyRefusesHugeBody(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	body := svc + "# " + strings.Repeat("x", maxApply) + "\n"
	if rec := call(t, s, "POST", "/v1/apply", tok, body); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("huge body: %d %.80s", rec.Code, rec.Body)
	}
	if s.Store().Get(spec.KindService, "s") != nil {
		t.Fatal("a refused apply wrote")
	}
}

// A write that lost its leader is the server's trouble, not the caller's:
// clients try again on 503.
func TestErrCode(t *testing.T) {
	for err, want := range map[error]int{
		raft.ErrNotLeader:      http.StatusServiceUnavailable,
		raft.ErrLeadershipLost: http.StatusServiceUnavailable,
		raft.ErrClosed:         http.StatusServiceUnavailable,
		store.ErrConflict:      http.StatusConflict,
	} {
		if got := errCode(err); got != want {
			t.Errorf("%v: %d, want %d", err, got, want)
		}
	}
}

// A read's index is never newer than what it returned, or a blocking
// query from it would sleep through a write.
func TestListIndexMatchesData(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, svc))
	rec := call(t, s, "GET", "/v1/objects/Service", tok, nil)
	var objs []*spec.Object
	if err := json.Unmarshal(rec.Body.Bytes(), &objs); err != nil || len(objs) != 1 {
		t.Fatalf("%v %s", err, rec.Body)
	}
	if got, want := rec.Header().Get("X-Nothing-Index"), s.Store().Get(spec.KindService, "s").Version; got == "" || got != jsonNum(want) {
		t.Fatalf("index %s, object at %d", got, want)
	}
}

func jsonNum(v uint64) string { b, _ := json.Marshal(v); return string(b) }

// A write based on a version that moved answers 409, so callers can tell
// a race from a bad request.
func TestStaleWriteIsConflict(t *testing.T) {
	if got := errCode((&store.Result{Errors: []string{"", "conflict: Node/n1 is at version 3, not 2"}}).Err()); got != http.StatusConflict {
		t.Fatalf("conflict from a result: %d", got)
	}
}

// A write that lands between an apply's read and its write (the
// controllers' status, a node's heartbeat) isn't the caller's conflict:
// the apply, the rollback and the cordon go again on what's there now.
func TestWritesGoAgainAfterARace(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, svc))
	hb := node.Heartbeat{Status: spec.NodeStatus{IP: "10.0.0.1", Address: "n1:4650", Ready: true, Runtimes: []string{"exec"}}}
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, hb); rec.Code != 200 {
		t.Fatalf("heartbeat: %d %s", rec.Code, rec.Body)
	}
	touch := func(kind, name string) func() {
		left := 2
		return func() {
			if left--; left < 0 {
				return
			}
			cur := s.Store().Get(kind, name)
			r, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Status(kind, name, cur.Status)}})
			if err != nil || r.Err() != nil {
				t.Errorf("touch: %v %v", err, r)
			}
		}
	}
	s.beforeWrite = touch(spec.KindService, "s")
	if rs := results(t, call(t, s, "POST", "/v1/apply", tok, svcRun("61"))); rs[0].Action != "changed" || rs[0].Generation != 2 {
		t.Fatalf("apply: %+v", rs)
	}
	if got := runOf(t, s); got != "sleep 61" {
		t.Fatalf("after the apply: %q", got)
	}
	s.beforeWrite = touch(spec.KindService, "s")
	if rec := call(t, s, "POST", "/v1/objects/Service/s/rollback", tok, nil); rec.Code != 200 {
		t.Fatalf("rollback: %d %s", rec.Code, rec.Body)
	}
	if got := runOf(t, s); got != "sleep 60" {
		t.Fatalf("after the rollback: %q", got)
	}
	s.beforeWrite = touch(spec.KindNode, "n1")
	if rec := call(t, s, "POST", "/v1/nodes/n1/spec", tok, spec.NodeSpec{Unschedulable: true}); rec.Code != 200 {
		t.Fatalf("cordon: %d %s", rec.Code, rec.Body)
	}
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.Store().Get(spec.KindNode, "n1"))
	if !n.Spec.Unschedulable || !n.Status.Ready {
		t.Fatalf("node after the cordon: %+v %+v", n.Spec, n.Status)
	}
	// Racing forever still ends, as a conflict.
	s.beforeWrite = func() {
		cur := s.Store().Get(spec.KindService, "s")
		s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Status(spec.KindService, "s", cur.Status)}})
	}
	if rec := call(t, s, "POST", "/v1/apply", tok, svcRun("62")); rec.Code != http.StatusConflict {
		t.Fatalf("always raced: %d %s", rec.Code, rec.Body)
	}
	s.beforeWrite = nil
}

// An apply that says which generation it changes loses to one that got
// there first, so reading an object, changing it and applying it back
// can't undo somebody else's change.
func TestApplyOnlyOverTheGenerationRead(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	sec := func(data string) string { return "kind: Secret\nname: app\nspec: {data: {" + data + "}}\n" }
	if rec := call(t, s, "POST", "/v1/apply?generation=3", tok, sec("a: '1'")); rec.Code != http.StatusConflict {
		t.Fatalf("over generation 3 of what isn't there: %d %s", rec.Code, rec.Body)
	}
	if rs := results(t, call(t, s, "POST", "/v1/apply?generation=0", tok, sec("a: '1'"))); rs[0].Action != "created" {
		t.Fatalf("new: %+v", rs)
	}
	if rec := call(t, s, "POST", "/v1/apply?generation=0", tok, sec("b: '2'")); rec.Code != http.StatusConflict {
		t.Fatalf("made twice: %d %s", rec.Code, rec.Body)
	}
	if rs := results(t, call(t, s, "POST", "/v1/apply?generation=1", tok, sec("a: '1', b: '2'"))); rs[0].Generation != 2 {
		t.Fatalf("over generation 1: %+v", rs)
	}
	if rec := call(t, s, "POST", "/v1/apply?generation=1", tok, sec("a: '1', c: '3'")); rec.Code != http.StatusConflict {
		t.Fatalf("over a generation that has gone: %d %s", rec.Code, rec.Body)
	}
	if rec := call(t, s, "POST", "/v1/apply?generation=1", tok, sec("a: '1'")+"---\n"+svc); rec.Code != http.StatusBadRequest {
		t.Fatalf("two objects over one generation: %d %s", rec.Code, rec.Body)
	}
	if rec := call(t, s, "POST", "/v1/apply?generation=x", tok, sec("a: '1'")); rec.Code != http.StatusBadRequest {
		t.Fatalf("generation x: %d %s", rec.Code, rec.Body)
	}
}

func TestHeartbeatVersionsInNodeList(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	for _, want := range []map[string]any{
		{"version": "v2", "supervisorVersion": "v1", "installedVersion": "v2", "idleUpgrade": "reports"},
		{"version": "v2", "supervisorVersion": "v2", "installedVersion": "v2"},
		{"version": "v2"}, // an older agent must clear, not inherit, the other versions
	} {
		rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, map[string]any{"status": want})
		if rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body)
		}
		rec = call(t, s, "GET", "/v1/objects/Node", tok, nil)
		var nodes []struct {
			Status map[string]any `json:"status"`
		}
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &nodes) != nil || len(nodes) != 1 {
			t.Fatal(rec.Code, rec.Body)
		}
		for _, key := range []string{"version", "supervisorVersion", "installedVersion", "idleUpgrade"} {
			if got := nodes[0].Status[key]; got != want[key] {
				t.Fatalf("%s: got %v, want %v", key, got, want[key])
			}
		}
	}
}

// A heartbeat with news (labels, a new address) that finds the node
// written under it (a cordon, the controllers) reads it again: the agent
// isn't told 409 and left to look late.
func TestHeartbeatGoesAgainAfterARace(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	hb := node.Heartbeat{Status: spec.NodeStatus{IP: "10.0.0.1", Address: "n1:4650", Ready: true, Runtimes: []string{"exec"}}}
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, hb); rec.Code != 200 {
		t.Fatalf("heartbeat: %d %s", rec.Code, rec.Body)
	}
	once := true
	s.beforeWrite = func() {
		if !once {
			return
		}
		once = false
		n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.Store().Get(spec.KindNode, "n1"))
		n.Spec.Unschedulable = true
		if r, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Put(n.Object())}}); err != nil || r.Err() != nil {
			t.Errorf("cordon: %v %v", err, r)
		}
	}
	hb.Labels = map[string]string{"zone": "a"}
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, hb); rec.Code != 200 {
		t.Fatalf("heartbeat racing a cordon: %d %s", rec.Code, rec.Body)
	}
	n, _ := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.Store().Get(spec.KindNode, "n1"))
	if !n.Spec.Unschedulable || n.Labels["zone"] != "a" {
		t.Fatalf("after both: %+v %v", n.Spec, n.Labels)
	}
}

// A watch answers a watcher that asked for it with "nothing new" in place
// of the objects it has, and sends each object as it is now once one
// changes.
func TestWatchUnchangedAndChanged(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	doc := "kind: Config\nname: app\nspec:\n  data: {level: \"%s\"}\n---\nkind: Secret\nname: db\nspec:\n  data: {password: hunter2}\n"
	if rec := call(t, s, "POST", "/v1/apply", tok, fmt.Sprintf(doc, "info")); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	watch := func(query string) node.Watch {
		t.Helper()
		rec := call(t, s, "GET", "/v1/watch?kinds=Config,Secret"+query, tok, nil)
		if rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body)
		}
		var w node.Watch
		if err := json.Unmarshal(rec.Body.Bytes(), &w); err != nil {
			t.Fatalf("%v: %s", err, rec.Body)
		}
		if got := rec.Header().Get("X-Nothing-Index"); got != fmt.Sprint(w.Index) {
			t.Fatalf("header index %s, body %d", got, w.Index)
		}
		return w
	}
	specOf := func(w node.Watch, ref string) string {
		t.Helper()
		for _, o := range w.Objects {
			if o.Ref() == ref {
				if len(o.History) > 0 {
					t.Fatalf("%s came with its history", ref)
				}
				return string(o.Spec)
			}
		}
		t.Fatalf("no %s in %d objects", ref, len(w.Objects))
		return ""
	}
	first := watch("")
	if len(first.Objects) != 2 || first.Unchanged || !strings.Contains(specOf(first, "Config/app"), "info") || !strings.Contains(specOf(first, "Secret/db"), "hunter2") {
		t.Fatalf("first watch: %+v", first)
	}
	at := fmt.Sprintf("&wait=10ms&index=%d", first.Index)
	// An agent that doesn't ask for it gets everything again.
	if w := watch(at); len(w.Objects) != 2 || w.Unchanged {
		t.Fatalf("watch without unchanged=1: %d objects, unchanged %v", len(w.Objects), w.Unchanged)
	}
	if w := watch(at + "&unchanged=1"); !w.Unchanged || len(w.Objects) != 0 || w.Index != first.Index {
		t.Fatalf("nothing new: %+v", w)
	}
	// A change, twice: the second has a history to leave out, and neither
	// answer is the one kept from before.
	for _, level := range []string{"debug", "trace"} {
		if rec := call(t, s, "POST", "/v1/apply", tok, fmt.Sprintf(doc, level)); rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body)
		}
		w := watch(at + "&unchanged=1")
		if w.Unchanged || w.Index <= first.Index || len(w.Objects) != 2 || !strings.Contains(specOf(w, "Config/app"), level) || !strings.Contains(specOf(w, "Secret/db"), "hunter2") {
			t.Fatalf("after %s: %+v", level, w)
		}
		if again := watch(""); len(again.Objects) != 2 || !strings.Contains(specOf(again, "Config/app"), level) {
			t.Fatalf("again after %s: %+v", level, again)
		}
	}
	// With nothing of a kind, the list is still a list.
	rec := call(t, s, "GET", "/v1/watch?kinds=Route", tok, nil)
	if got := strings.TrimSpace(rec.Body.String()); got != `{"index":0,"objects":[]}` {
		t.Fatalf("no objects: %s", got)
	}
}

// An agent that says again what the servers already have writes nothing:
// a write would be a new version, and a watch for every agent.
func TestSameStatusWritesNothing(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	hb := node.Heartbeat{Status: spec.NodeStatus{Address: "10.0.0.1:4647", IP: "10.0.0.1", OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}}}
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, hb); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	if rec := call(t, s, "POST", "/v1/apply", tok, "kind: Service\nname: web\nspec:\n  run: {exec: sleep 60}\n"); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	var in *spec.Object
	for deadline := time.Now().Add(10 * time.Second); in == nil; time.Sleep(10 * time.Millisecond) {
		if objs, _ := s.store.List(spec.KindInstance, nil); len(objs) == 1 {
			in = objs[0]
		} else if time.Now().After(deadline) {
			t.Fatal("no instance")
		}
	}
	report := func(st spec.InstanceStatus) int {
		t.Helper()
		rec := call(t, s, "POST", "/v1/nodes/n1/status", tok, []node.StatusUpdate{{Name: in.Name, UID: in.UID, Status: st}})
		if rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body)
		}
		var out struct {
			Written int `json:"written"`
		}
		json.Unmarshal(rec.Body.Bytes(), &out)
		return out.Written
	}
	running := spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, ReadySince: time.Now().UTC()}
	if n := report(running); n != 1 {
		t.Fatalf("first report wrote %d", n)
	}
	before := s.store.Get(spec.KindInstance, in.Name)
	if n := report(running); n != 0 {
		t.Fatalf("the same report wrote %d", n)
	}
	if after := s.store.Get(spec.KindInstance, in.Name); after != before {
		t.Fatalf("version %d, was %d", after.Version, before.Version)
	}
	running.Ready = false
	if n := report(running); n != 1 {
		t.Fatalf("a change wrote %d", n)
	}
}

// A watcher that asks for deltas ends up, after every change, with what a
// full watch would have sent: checked over random writes and deletes of
// every kind an agent watches, by watchers that ask after each change and
// ones that fall behind.
func TestWatchDeltaAddsUpToTheFullWatch(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	const kinds = "Node,Instance,Secret,Config,Route"
	watch := func(query string) node.Watch {
		t.Helper()
		rec := call(t, s, "GET", "/v1/watch?kinds="+kinds+query, tok, nil)
		if rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body)
		}
		var w node.Watch
		if err := json.Unmarshal(rec.Body.Bytes(), &w); err != nil {
			t.Fatalf("%v: %s", err, rec.Body)
		}
		if got := rec.Header().Get("X-Nothing-Index"); got != fmt.Sprint(w.Index) {
			t.Fatalf("header index %s, body %d", got, w.Index)
		}
		return w
	}
	type watcher struct {
		index  uint64
		objs   []*spec.Object
		every  int // asks after every this many changes
		deltas int
	}
	rng := rand.New(rand.NewSource(1))
	apply := func(doc string) {
		t.Helper()
		if rec := call(t, s, "POST", "/v1/apply", tok, doc); rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body, doc)
		}
	}
	apply("kind: Config\nname: first\nspec:\n  data: {v: \"1\"}\n")
	watchers := []*watcher{{every: 1}, {every: 3}, {every: 17}}
	for _, w := range watchers {
		first := watch("")
		w.index, w.objs = first.Index, first.Objects
	}
	change := func() {
		t.Helper()
		n := rng.Intn(6)
		switch rng.Intn(9) {
		case 0, 1:
			apply(fmt.Sprintf("kind: Config\nname: c%d\nspec:\n  data: {v: \"%d\"}\n", n, rng.Intn(1000)))
		case 2:
			apply(fmt.Sprintf("kind: Secret\nname: s%d\nspec:\n  data: {v: \"%d\"}\n", n, rng.Intn(1000)))
		case 3:
			apply(fmt.Sprintf("kind: Route\nname: r%d\nspec:\n  host: h%d.example.com\n  service: web\n  port: http\n", n, rng.Intn(1000)))
		case 4:
			hb := node.Heartbeat{Labels: map[string]string{"v": fmt.Sprint(rng.Intn(1000))}, Status: spec.NodeStatus{Address: fmt.Sprintf("10.0.0.%d:4647", n+1), IP: fmt.Sprintf("10.0.0.%d", n+1), OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}}}
			if rec := call(t, s, "POST", fmt.Sprintf("/v1/nodes/n%d/heartbeat", n), tok, hb); rec.Code != 200 {
				t.Fatal(rec.Code, rec.Body)
			}
		case 5:
			// A service the controllers place and replace: instances
			// come, change and go on their own.
			apply(fmt.Sprintf("kind: Service\nname: web%d\nspec:\n  replicas: %d\n  run: {exec: \"sleep %d\"}\n", n%2, 1+rng.Intn(3), 60+rng.Intn(5)))
		case 6:
			objs, _ := s.store.List(spec.KindInstance, nil)
			if len(objs) == 0 {
				return
			}
			o := objs[rng.Intn(len(objs))]
			st, _ := json.Marshal(spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: rng.Intn(2) == 0, Restarts: rng.Intn(1000)})
			op := store.Status(spec.KindInstance, o.Name, st)
			op.UID = o.UID
			if _, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{op}}); err != nil {
				t.Fatal(err)
			}
		default:
			kind := []string{"Config", "Secret", "Route", "Node", "Service"}[rng.Intn(5)]
			name := fmt.Sprintf("%s%d", map[string]string{"Config": "c", "Secret": "s", "Route": "r", "Node": "n", "Service": "web"}[kind], n)
			if kind == "Service" {
				name = fmt.Sprintf("web%d", n%2)
			}
			if _, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Delete(kind, name)}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	same := func(a, b []*spec.Object) bool {
		x, _ := json.Marshal(a)
		y, _ := json.Marshal(b)
		return bytes.Equal(x, y)
	}
	for step := 1; step <= 400; step++ {
		change()
		if step%40 == 0 {
			time.Sleep(30 * time.Millisecond) // the controllers have their say
		}
		for _, w := range watchers {
			if step%w.every != 0 {
				continue
			}
			// The controllers write too: ask until the delta, the full
			// watch and a look at the index after both agree on it.
			// An answer's objects are read after its index, so either
			// may hold a write past the index it names.
			for try := 0; ; try++ {
				got := watch(fmt.Sprintf("&wait=1ms&unchanged=1&delta=1&index=%d", w.index))
				switch {
				case got.Unchanged:
				case got.Delta:
					all, ok := got.Merge(w.objs)
					if !ok {
						t.Fatalf("step %d: a delta from %d to %d doesn't fit", step, w.index, got.Index)
					}
					if got.Index <= w.index {
						t.Fatalf("step %d: a delta to %d from %d", step, got.Index, w.index)
					}
					if len(got.Objects) >= len(all) && len(all) > 3 {
						t.Fatalf("step %d: the delta sent all %d objects", step, len(all))
					}
					w.index, w.objs = got.Index, all
					w.deltas++
				default:
					t.Fatalf("step %d: a full answer to a delta request from %d (index %d)", step, w.index, got.Index)
				}
				full := watch("")
				if full.Index == w.index && s.store.KindIndex(strings.Split(kinds, ",")...) == w.index {
					if !same(full.Objects, w.objs) {
						a, _ := json.Marshal(full.Objects)
						b, _ := json.Marshal(w.objs)
						t.Fatalf("step %d, watcher every %d: at index %d\n full   %s\n merged %s", step, w.every, w.index, a, b)
					}
					break
				}
				if try > 200 {
					t.Fatalf("step %d: the store never held still", step)
				}
			}
		}
	}
	for _, w := range watchers {
		if w.deltas < 400/w.every/2 {
			t.Fatalf("watcher every %d took only %d deltas", w.every, w.deltas)
		}
	}
	// What a watcher has from another history doesn't fit, and it's told.
	w := watchers[0]
	if len(w.objs) == 0 {
		t.Fatal("nothing left to watch")
	}
	c := *w.objs[0]
	c.Version--
	stale := append([]*spec.Object{&c}, w.objs[1:]...)
	apply("kind: Config\nname: last\nspec:\n  data: {v: \"1\"}\n")
	got := watch(fmt.Sprintf("&wait=1ms&unchanged=1&delta=1&index=%d", w.index))
	if !got.Delta {
		t.Fatalf("no delta: %+v", got)
	}
	if _, ok := got.Merge(stale); ok {
		t.Fatal("a delta fitted objects at another version")
	}
	if _, ok := got.Merge(w.objs[1:]); ok {
		t.Fatal("a delta fitted with an object missing")
	}
	if _, ok := got.Merge(w.objs); !ok {
		t.Fatal("the delta doesn't fit what it was asked from")
	}
	// An old agent, which doesn't ask, gets everything.
	if old := watch(fmt.Sprintf("&wait=1ms&index=%d", w.index)); old.Delta || len(old.Live) != 0 || len(old.Objects) < len(w.objs) {
		t.Fatalf("without delta=1: delta %v, %d live, %d objects", old.Delta, len(old.Live), len(old.Objects))
	}
}

// A list of all of a kind is sent from the JSON kept for watches: byte
// for byte what a list through a selector, which encodes, sends.
func TestListFromWatchJSONIsTheList(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	for i := range 3 {
		hb := node.Heartbeat{Labels: map[string]string{"zone": "a<b>&c"}, Status: spec.NodeStatus{Address: fmt.Sprintf("10.0.0.%d:4647", i+1), IP: fmt.Sprintf("10.0.0.%d", i+1), OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}}}
		if rec := call(t, s, "POST", fmt.Sprintf("/v1/nodes/n%d/heartbeat", i), tok, hb); rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body)
		}
	}
	for _, v := range []string{"1", "2"} { // twice, so the service has a history
		doc := "kind: Service\nname: web\nspec:\n  replicas: 2\n  run: {exec: \"sleep 6" + v + "\"}\n  env: {NOTE: \"a<b>&c \\u00e9\"}\n---\nkind: Config\nname: c\nspec:\n  data: {v: \"" + v + "\"}\n---\nkind: Route\nname: r\nspec:\n  host: h.example.com\n  service: web\n  port: http\n"
		if rec := call(t, s, "POST", "/v1/apply", tok, doc); rec.Code != 200 {
			t.Fatal(rec.Code, rec.Body)
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if objs, _ := s.store.List(spec.KindInstance, nil); len(objs) >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no instances")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, kind := range []string{"Node", "Service", "Instance", "Config", "Route", "Job", "Pool"} {
		for try := 0; ; try++ {
			fast := call(t, s, "GET", "/v1/objects/"+kind, tok, nil)
			slow := call(t, s, "GET", "/v1/objects/"+kind+"?selector=!nolabel", tok, nil)
			if fast.Code != 200 || slow.Code != 200 {
				t.Fatal(kind, fast.Code, slow.Code)
			}
			if fast.Header().Get("X-Nothing-Index") != slow.Header().Get("X-Nothing-Index") && try < 50 {
				continue // the controllers wrote in between
			}
			if fast.Body.String() != slow.Body.String() || fast.Header().Get("Content-Type") != slow.Header().Get("Content-Type") {
				t.Fatalf("%s:\n kept    %s\n encoded %s", kind, fast.Body, slow.Body)
			}
			if kind == "Service" && strings.Contains(fast.Body.String(), `"history"`) {
				t.Fatalf("a list with the history: %s", fast.Body)
			}
			break
		}
	}
	// Secrets never come from there: a list hides their values.
	if rec := call(t, s, "POST", "/v1/apply", tok, "kind: Secret\nname: s\nspec:\n  data: {k: hunter2}\n"); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body)
	}
	call(t, s, "GET", "/v1/watch?kinds=Secret", tok, nil)
	if rec := call(t, s, "GET", "/v1/objects/Secret", tok, nil); rec.Code != 200 || strings.Contains(rec.Body.String(), "hunter2") || !strings.Contains(rec.Body.String(), `"name":"s"`) {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestCapacityCeiling(t *testing.T) {
	for _, in := range []spec.NodeStatus{{}, {CPU: 2000, Memory: 4096}, {CPU: 1000, Memory: 128}} {
		(Ceiling{CPU: 1000, Memory: 128}).bound(&in)
		if in.CPU != 1000 || in.Memory != 128 {
			t.Fatal(in)
		}
		(Ceiling{CPU: 2000, Memory: 256}).bound(&in)
		if in.CPU != 1000 || in.Memory != 128 {
			t.Fatal(in)
		}
	}
}
