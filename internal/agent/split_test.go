package agent

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestSupervisorProxy(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "s")
	ln, err := listenSupervisor(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/agent/top" || r.Header.Get("Authorization") != "" {
			t.Error("bad callback")
		}
		w.WriteHeader(204)
	})}
	defer srv.Close()
	go srv.Serve(ln)
	h := (&Config{Token: "test"}).handler(nil, supervisorProxy(path), http.NotFoundHandler())
	for tok, want := range map[string]int{"bad": 401, "test": 204} {
		req := httptest.NewRequest("GET", "/v1/agent/top", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("got %d, want %d", w.Code, want)
		}
	}
}
