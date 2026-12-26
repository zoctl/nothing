package agent

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestIngressUpgradeTraffic(t *testing.T) {
	var g upgradeTraffic
	calls := 0
	handler := g.ingress(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if g.idle(true) {
			t.Fatal("idle during request")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	request := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
		if w.Code != want {
			t.Fatalf("status %d want %d", w.Code, want)
		}
	}
	if !g.idle(false) {
		t.Fatal("not initially idle")
	}
	request(http.StatusNoContent)
	if !g.enter() {
		t.Fatal("TCP admission denied")
	}
	request(http.StatusNoContent)
	if g.idle(true) {
		t.Fatal("lost concurrent TCP session")
	}
	g.leave()
	if !g.idle(true) {
		t.Fatal("not idle after both completed")
	}
	request(http.StatusServiceUnavailable)
	if calls != 2 || g.enter() {
		t.Fatal("admitted traffic after final check")
	}
}
