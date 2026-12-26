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
		strings.Repeat(" ", maxWorkerKeys+1),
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
