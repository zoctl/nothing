package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func replaceWorkerKeys(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path+".new", []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
}

const futureExpiry = "2099-01-01T00:00:00Z"

func workerLines(a, b string) string {
	return "alice " + tokenHash(a) + " " + futureExpiry + "\nbob " + tokenHash(b) + " " + futureExpiry + "\n"
}

func TestWorkerKeys(t *testing.T) {
	ws := Workers{"alice": {CPU: 1}, "bob": {CPU: 2}}
	file := filepath.Join(t.TempDir(), "keys")
	var c workerKeyCache
	good := workerLines("a", "b")
	expiry, _ := time.Parse(time.RFC3339, futureExpiry)
	for _, bad := range []string{
		good + good, workerLines("a", "a"), strings.Replace(good, "bob", "unknown", 1),
		strings.Replace(good, tokenHash("b"), "invalid", 1), good + "extra", strings.Replace(good, futureExpiry, "", 1),
		strings.Replace(good, futureExpiry, "0001-01-01T00:00:00Z", 1), strings.Replace(good, futureExpiry, "2099-01-01T00:00:00.1Z", 1),
		strings.Repeat(" ", maxPolicyBytes+1),
	} {
		replaceWorkerKeys(t, file, good)
		w := c.load(file, ws)["alice"]
		if w.CPU != 1 || !w.validAt(expiry.Add(-time.Nanosecond)) || w.validAt(expiry) || w.validAt(expiry.Add(time.Second)) {
			t.Fatal("placement or expiry")
		}
		replaceWorkerKeys(t, file, bad)
		if c.load(file, ws) != nil {
			t.Fatal("bad replacement accepted")
		}
	}
	replaceWorkerKeys(t, file, good)
	if len(c.load(file, ws)) != 2 {
		t.Fatal("not restored")
	}
	if err := os.Chmod(file, 0644); err != nil {
		t.Fatal(err)
	}
	if c.load(file, ws) != nil {
		t.Fatal("read public file")
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if c.load(file, ws) != nil {
		t.Fatal("cached removed credentials")
	}
	replaceWorkerKeys(t, file, "")
	if got := c.load(file, ws); got == nil || len(got) != 0 {
		t.Fatal("empty file must revoke all")
	}
}

func TestRetireExpiredWorkerKey(t *testing.T) {
	dir := t.TempDir()
	key, keys := dir+"/worker.key", dir+"/worker.keys"
	expired := "alice " + tokenHash("a") + " 2000-01-01T00:00:00Z build/13\n"
	keep := "bob " + tokenHash("b") + " " + futureExpiry + " build/14\n"
	replaceWorkerKeys(t, key, expired)
	replaceWorkerKeys(t, keys, expired+keep)
	got, err := RetireWorkerKey(key, keys)
	if err != nil || string(got) != keep {
		t.Fatal("failed to remove expired record")
	}
}

func TestRetireWorkerKeyRejectsInvalidRecords(t *testing.T) {
	dir := t.TempDir()
	key, keys := filepath.Join(dir, "worker.key"), filepath.Join(dir, "worker.keys")
	digest := tokenHash("a")
	ordinary := "alice " + digest + " " + futureExpiry + "\n"
	line := strings.TrimSpace(ordinary) + " build/13\n"
	other := "bob " + tokenHash("b") + " " + futureExpiry + " build/14\n"
	for name, tc := range map[string]struct{ key, policy string }{
		"empty key":        {"", line},
		"multiple keys":    {line + other, line + other},
		"ordinary":         {ordinary, ordinary},
		"missing":          {line, other},
		"shortened":        {line, strings.Replace(line, futureExpiry, "2000-01-01T00:00:00Z", 1)},
		"changed name":     {line, strings.Replace(line, "alice", "other", 1)},
		"rotated":          {line, strings.Replace(line, digest, tokenHash("new"), 1)},
		"renewed":          {line, strings.Replace(line, "2099", "2100", 1)},
		"changed run":      {line, strings.Replace(line, "build", "test", 1)},
		"stale UID":        {line, strings.Replace(line, "build/13", "build/14", 1)},
		"missing pin":      {line, ordinary},
		"duplicate match":  {line, line + line},
		"duplicate name":   {line, line + other + strings.Replace(other, tokenHash("b"), tokenHash("c"), 1)},
		"duplicate digest": {line, line + other + strings.Replace(other, "bob", "carol", 1)},
		"invalid name":     {line, line + strings.Replace(other, "bob", "bad.name", 1)},
		"invalid digest":   {line, line + strings.Replace(other, tokenHash("b"), "bad", 1)},
		"invalid expiry":   {line, line + strings.Replace(other, "Z", "+00:00", 1)},
		"invalid pin":      {line, line + strings.Replace(other, "build/14", "build/01", 1)},
		"extra field":      {line, line + strings.TrimSpace(other) + " extra"},
	} {
		t.Run(name, func(t *testing.T) {
			replaceWorkerKeys(t, key, tc.key)
			replaceWorkerKeys(t, keys, tc.policy)
			if got, err := RetireWorkerKey(key, keys); err == nil || got != nil || strings.Contains(err.Error(), digest) {
				t.Fatal("accepted invalid retirement or disclosed a digest")
			}
		})
	}
}

func TestRetireWorkerKeyRejectsUnsafeFiles(t *testing.T) {
	dir := t.TempDir()
	key, keys := filepath.Join(dir, "worker.key"), filepath.Join(dir, "worker.keys")
	line := "alice " + tokenHash("a") + " " + futureExpiry + " build/13\n"
	reject := func(a, b string) {
		t.Helper()
		if got, err := RetireWorkerKey(a, b); err == nil || got != nil {
			t.Fatal("accepted unsafe input")
		}
	}
	replaceWorkerKeys(t, key, line)
	replaceWorkerKeys(t, keys, line)
	reject(key, key)
	for _, path := range []string{key, keys} {
		if err := os.Chmod(path, 0644); err != nil {
			t.Fatal(err)
		}
		reject(key, keys)
		replaceWorkerKeys(t, path, line+strings.Repeat(" ", maxPolicyBytes))
		reject(key, keys)
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		reject(key, keys)
		if err := os.Symlink("original", path); err != nil {
			t.Fatal(err)
		}
		replaceWorkerKeys(t, filepath.Join(dir, "original"), line)
		reject(key, keys)
		replaceWorkerKeys(t, path, line)
	}
}

func TestWorkerPlacementKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys")
	s := &Server{store: store.New(), beats: map[string]time.Time{}, workerBeats: map[string]string{},
		cfg: Config{Workers: Workers{"alice": {}, "bob": {}}, WorkerKeysFile: path, HeartbeatTTL: time.Minute}}
	n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "alice"}, Status: spec.NodeStatus{Ready: true, Runtimes: []string{"exec"}}}
	j := &spec.Job{Meta: spec.Meta{Kind: spec.KindJob, Name: "build"}, Spec: spec.JobSpec{Template: spec.Template{Run: spec.Run{Exec: "build"}}}}
	if err := guardWrite(s.store, store.Put(n.Object()), store.Put(j.Object())); err != nil {
		t.Fatal(err)
	}
	plan := func(want bool) *ctrl.View {
		t.Helper()
		v, _ := ctrl.Load(s.store)
		s.controllerClock(v)
		s.workerGrants(v)
		controllerOps(v)
		if (len(v.Instances) == 1) != want || (v.PlacementNodes["alice"] != 0) != want || s.checkPlacement(v) != nil {
			t.Fatalf("want placement %t, got %d assignments", want, len(v.Instances))
		}
		return v
	}
	replaceWorkerKeys(t, path, workerLines("a", "b"))
	s.beginTermLocked(1)
	plan(false)
	s.beats["alice"], s.workerBeats["alice"] = time.Now(), tokenHash("a")
	s.beginTermLocked(1) // first controller tick after a heartbeat
	v := plan(true)
	check := s.workerGuard("alice", s.activeWorkers()["alice"])
	replaceWorkerKeys(t, path, workerLines("new", "b"))
	plan(false)
	if s.checkPlacement(v) == nil || check() == nil {
		t.Fatal("accepted a queued assignment or report after observing rotation")
	}
	s.beats["alice"], s.workerBeats["alice"] = time.Now(), tokenHash("new")
	v = plan(true)
	grant := v.WorkerGrants["alice"]
	grant.Expires = time.Now()
	v.WorkerGrants["alice"] = grant
	if s.checkPlacement(v) == nil {
		t.Fatal("accepted an expired assignment at append")
	}
	for _, data := range []string{"", "broken", strings.Replace(workerLines("new", "b"), futureExpiry, "2000-01-01T00:00:00Z", 1)} {
		replaceWorkerKeys(t, path, data)
		plan(false)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	plan(false)
	replaceWorkerKeys(t, path, workerLines("new", "b"))
	s.beginTermLocked(2)
	plan(false)
	if s.workerBeats["alice"] != "" || s.beats["alice"] != s.leaderSince {
		t.Fatal("carried worker evidence across an election")
	}
}

// Run a change after authentication as wait sets up the long poll.
type workerWaitContext struct {
	context.Context
	change func()
}

func (c workerWaitContext) Deadline() (time.Time, bool) { c.change(); return c.Context.Deadline() }

type workerBody struct {
	io.Reader
	change func()
}

func (b workerBody) Read(buf []byte) (int, error) { b.change(); return b.Reader.Read(buf) }

func testWorkerRevocation(t *testing.T, s, f *Server, m *mem, a, b string, index uint64) {
	t.Helper()
	path := s.cfg.WorkerKeysFile
	h := s.WithWorkers(Auth(tok, s.Handler()))
	next := workerPrefix + strings.Repeat("c", 64)
	change := func() { replaceWorkerKeys(t, path, workerLines(next, b)) }
	reset := func() { replaceWorkerKeys(t, path, workerLines(a, b)) }
	defer reset()
	for _, unchanged := range []bool{true, false} {
		reset()
		ctx := workerWaitContext{t.Context(), sync.OnceFunc(func() {
			change()
			if !unchanged {
				results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Secret\nname: db\nspec: {data: {user: after-revocation, password: private-key}}\n"))
			}
		})}
		req := httptest.NewRequestWithContext(ctx, "GET", "https://example.com/v1/watch?wait=1ms&unchanged=1&index="+strconv.FormatUint(index, 10), nil)
		req.Header.Set("Authorization", "Bearer "+a)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != 401 || strings.Contains(w.Body.String(), "after-revocation") {
			t.Fatalf("watch after revocation: %d", w.Code)
		}
	}
	for op, body := range map[string]string{"heartbeat": "{}", "status": "[]"} {
		reset()
		req := httptest.NewRequest("POST", "https://example.com/v1/nodes/alice/"+op, workerBody{strings.NewReader(body), sync.OnceFunc(change)})
		req.Header.Set("Authorization", "Bearer "+a)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != 401 {
			t.Fatalf("%s after revocation: %d", op, w.Code)
		}
	}
	follower := f.WithWorkers(Auth(tok, f.Handler()))
	const watch = "https://example.com/v1/watch"
	if serve(follower, "GET", watch, a, nil).Code != 401 || serve(follower, "GET", watch, next, nil).Code != 401 {
		t.Fatal("inconsistent rotation accepted")
	}
	replaceWorkerKeys(t, f.cfg.WorkerKeysFile, workerLines(next, b))
	defer replaceWorkerKeys(t, f.cfg.WorkerKeysFile, workerLines(a, b))
	if got := serve(follower, "GET", watch, next, nil); got.Code != 200 || !strings.Contains(got.Body.String(), "after-revocation") {
		t.Fatal("new key did not receive assignment")
	}
	addr := s.cfg.Workers["alice"].Address
	m.mu.Lock()
	m.h[addr] = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+CallbackToken(next, "alice") {
			t.Error("stale callback key")
		}
	})
	m.mu.Unlock()
	callback := func() error {
		req, _ := http.NewRequest("GET", "https://"+addr+"/v1/agent/top", nil)
		res, err := s.callback(req, "alice")
		if err == nil {
			res.Body.Close()
		}
		return err
	}
	if err := callback(); err != nil {
		t.Fatal(err)
	}
	replaceWorkerKeys(t, path, strings.Replace(workerLines(next, b), futureExpiry, "2000-01-01T00:00:00Z", 1))
	if callback() == nil || serve(follower, "GET", watch, next, nil).Code != 401 || serve(follower, "GET", watch, b, nil).Code != 200 {
		t.Fatal("expiry not scoped to alice")
	}
	replaceWorkerKeys(t, path, workerLines(next, b))
	if callback() != nil || serve(follower, "GET", watch, next, nil).Code != 200 {
		t.Fatal("renewal failed")
	}
	replaceWorkerKeys(t, path, "")
	if callback() == nil || serve(follower, "GET", watch, next, nil).Code != 401 {
		t.Fatal("removed worker still active")
	}
	replaceWorkerKeys(t, path, "broken")
	if callback() == nil || serve(follower, "GET", watch, b, nil).Code != 401 {
		t.Fatal("bad file did not block all worker credentials")
	}
}
