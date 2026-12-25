package server

import (
	"context"
	"net/http"
	"net/http/httptest"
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

func TestOnlineSnapshotLeader(t *testing.T) {
	peers := []string{"s1:4650", "s2:4650", "s3:4650"}
	m := &mem{h: map[string]http.Handler{}}
	ss := map[string]*Server{}
	for _, id := range peers {
		s, err := New(Config{ID: id, Peers: peers, Dir: t.TempDir(), Token: tok, Scheme: "https", HTTP: &http.Client{Transport: m},
			RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond})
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
}
