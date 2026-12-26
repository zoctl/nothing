package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestOnlineSnapshotAccess(t *testing.T) {
	worker := workerPrefix + strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, scheme, token, bearer string
		tls, duplicate              bool
	}{
		{"plaintext", "https", tok, tok, false, false},
		{"insecure cluster", "http", tok, tok, true, false},
		{"tokenless", "https", "", "", true, false},
		{"missing", "https", tok, "", true, false},
		{"wrong", "https", tok, "wrong", true, false},
		{"duplicate", "https", tok, tok, true, true},
		{"worker", "https", tok, worker, true, false},
		{"worker as server token", "https", worker, worker, true, false},
		{"scrape", "https", tok, ScrapeToken(tok), true, false},
		{"workflow", "https", tok, RunToken(tok, "build"), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Even without the outer Auth and WithWorkers middleware.
			s := &Server{cfg: Config{Scheme: tc.scheme, Token: tc.token}}
			r := httptest.NewRequest("POST", "https://example.com/v1/snapshot", nil)
			if !tc.tls {
				r.TLS = nil
				r.Header.Set("X-Forwarded-Proto", "https")
			}
			if tc.bearer != "" || tc.token == "" {
				r.Header.Set("Authorization", "Bearer "+tc.bearer)
			}
			if tc.duplicate {
				r.Header.Add("Authorization", "Bearer "+worker)
			}
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, r)
			if w.Code != 401 && w.Code != 403 {
				t.Fatalf("got %d, want denied", w.Code)
			}
		})
	}
}

type snapshotWriter struct {
	*httptest.ResponseRecorder
	beforeWrite func()
}

func (w snapshotWriter) Write(p []byte) (int, error) {
	w.beforeWrite()
	return w.ResponseRecorder.Write(p)
}

func TestBackupScope(t *testing.T) {
	const base = "https://example.com"
	credential := BackupPrefix + strings.Repeat("cd", 32)
	digest := tokenHash(credential)
	if _, err := ObserverToken(credential, "backup", time.Minute); err == nil {
		t.Fatal("backup token accepted as signing key")
	}
	if _, err := RecoveryBatch(store.New(), credential, strings.Repeat("ab", 32), RecoveryOmissions{}); err == nil {
		t.Fatal("backup token accepted as recovery key")
	}
	check := func(method, url, hash string, tokens ...string) {
		t.Helper()
		s := &Server{cfg: Config{Scheme: "https", Token: tok, BackupTokenSHA256: hash}}
		h := s.WithBackup(Auth(tok, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Fatal("reached general API") })))
		r := httptest.NewRequest(method, url, nil)
		for _, v := range tokens {
			r.Header.Add("Authorization", "Bearer "+v)
		}
		r.Header.Set("X-Forwarded-Proto", "https")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if (w.Code != 401 && w.Code != 403) || strings.Contains(w.Body.String(), credential) || w.Header().Get("Location") != "" {
			t.Errorf("%s %s: %d", method, url, w.Code)
		}
	}
	const path = "/v1/snapshot"
	for _, other := range []string{"/v1/status", "/v1/events", "/v1/metrics", "/v1/objects/Secret/db?reveal=1", "/v1/agent/top", "/v1/raft/join", "/v1/apply", "/v1/watch", "/v1/%73napshot", path + "?", path + "?x=1", path + "/", "/v1/../v1/snapshot"} {
		check("POST", base+other, digest, credential)
		check("GET", base+other, digest, credential)
	}
	check("GET", base+path, digest, credential)
	check("POST", "http://example.com"+path, digest, credential)
	check("POST", base+path, "", credential)
	check("POST", base+path, digest, credential, tok)
	check("POST", base+path, digest, tok, credential)
	check("POST", base+path, digest, BackupPrefix+strings.Repeat("ab", 32))
	check("POST", base+path, tokenHash(BackupPrefix+"bad"), BackupPrefix+"bad")
	check("POST", base+path, digest, digest)
}

func TestBackupKeysFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "backup-keys")
	a, b := BackupPrefix+strings.Repeat("ab", 32), BackupPrefix+strings.Repeat("cd", 32)
	grant := func(token string) string { return tokenHash(token) + " " + futureExpiry + "\n" }
	s := &Server{cfg: Config{Scheme: "https", Token: tok, BackupKeysFile: path}}
	allowed := func(token string) bool {
		r := httptest.NewRequest("POST", "https://example.com/v1/snapshot", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		return s.snapshotAuthorized(r)
	}
	replaceWorkerKeys(t, path, grant(a))
	if !allowed(a) || allowed(b) {
		t.Fatal("initial access")
	}
	replaceWorkerKeys(t, path, grant(a)+grant(b))
	if !allowed(a) || !allowed(b) {
		t.Fatal("overlap")
	}
	replaceWorkerKeys(t, path, grant(b))
	if allowed(a) || !allowed(b) {
		t.Fatal("rotation")
	}
	for _, invalid := range []string{"extra", grant(b), "bad " + futureExpiry, tokenHash(a) + " 2026-01-01T01:01:01.1Z", tokenHash(a) + " 2026-01-01T01:01:01+00:00"} {
		replaceWorkerKeys(t, path, grant(b)+invalid+"\n")
		if allowed(b) || ValidateBackup(tok, "", path, true) == nil {
			t.Fatal("bad policy accepted")
		}
	}
	replaceWorkerKeys(t, path, tokenHash(b)+" 2000-01-01T00:00:00Z\n")
	if allowed(b) {
		t.Fatal("expired")
	}
	replaceWorkerKeys(t, path, grant(b))
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if allowed(b) {
		t.Fatal("public policy")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if allowed(b) || !allowed(tok) {
		t.Fatal("missing policy")
	}
}
func TestOnlineSnapshotLeader(t *testing.T) {
	credential := BackupPrefix + strings.Repeat("cd", 32)
	peers := []string{"s1:4650", "s2:4650", "s3:4650"}
	m := &mem{h: map[string]http.Handler{}}
	ss := map[string]*Server{}
	for _, id := range peers {
		s, err := New(Config{ID: id, Peers: peers, Dir: t.TempDir(), Token: tok, Scheme: "https", HTTP: &http.Client{Transport: m},
			BackupTokenSHA256: tokenHash(credential), RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		ss[id] = s
		m.mu.Lock()
		m.h[id] = Auth(tok, s.Handler())
		m.mu.Unlock()
	}
	s, f := leader(t, ss)
	results(t, call(t, s, "POST", "/v1/apply", tok, svc))
	r := httptest.NewRequest("POST", "https://example.com/v1/snapshot", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	denied := httptest.NewRecorder()
	f.Handler().ServeHTTP(denied, r)
	if denied.Code != 503 || denied.Header().Get("Location") != "" {
		t.Fatal("follower must not serve, redirect or forward a checkpoint")
	}
	before := s.Raft().Status()
	w := httptest.NewRecorder()
	Auth(tok, s.Handler()).ServeHTTP(snapshotWriter{w, func() {
		busy := httptest.NewRecorder()
		s.Handler().ServeHTTP(busy, r)
		if busy.Code != http.StatusTooManyRequests {
			t.Fatalf("parallel export: %d", busy.Code)
		}
		// The response can't finish until the next write has applied.
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		o := &spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "after"}, Spec: []byte(`{}`)}
		batch := store.Encode(&store.Batch{Ops: []store.Op{store.Put(o)}})
		if _, err := s.Raft().Apply(ctx, batch); err != nil {
			t.Fatalf("Raft blocked on the response: %v", err)
		}
	}}, r)
	index, data, err := raft.DecodeCheckpoint(w.Body.Bytes())
	restored := store.New()
	if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || err != nil || index <= before.Applied ||
		index >= s.Raft().Status().Applied || restored.Restore(data) != nil || restored.Get(spec.KindService, "s") == nil || restored.Index() > index {
		t.Fatalf("bad checkpoint: HTTP %d, index %d", w.Code, index)
	}
	if s.Store().Get(spec.KindConfig, "after") == nil || restored.Get(spec.KindConfig, "after") != nil {
		t.Fatal("write during download should be in the live store only")
	}
	r.Header.Set("Authorization", "Bearer "+credential)
	for node, status := range map[*Server]int{s: 200, f: 503} {
		w := httptest.NewRecorder()
		node.WithBackup(Auth(tok, node.Handler())).ServeHTTP(w, r)
		if w.Code != status || w.Header().Get("Location") != "" || w.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("backup export: got %d, want %d and no redirect", w.Code, status)
		}
		if status == 200 {
			idx, data, err := raft.DecodeCheckpoint(w.Body.Bytes())
			if err != nil || idx <= index || restored.Restore(data) != nil || restored.Get(spec.KindConfig, "after") == nil {
				t.Fatal("backup token did not export a fresh checkpoint")
			}
		}
	}
	// Use the same live leader with a separate handler for the file policy.
	file := filepath.Join(t.TempDir(), "backup-keys")
	live := &Server{cfg: Config{Scheme: "https", Token: tok, BackupKeysFile: file}, raft: s.raft}
	h := live.Authenticated(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("general API") }))
	for _, status := range []int{200, 401} {
		line := ""
		if status == 200 {
			line = tokenHash(credential) + " " + futureExpiry + "\n"
		}
		replaceWorkerKeys(t, file, line)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatal(w.Code)
		}
	}
}
