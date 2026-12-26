package agent

import (
	"net/http"
	"sync"
)

// The assignment watch owns the upgrade decision, but the listeners
// admit work concurrently. Share one final check across all listeners.
type upgradeTraffic struct {
	mu       sync.Mutex
	active   int
	stopping bool
}

func (g *upgradeTraffic) idle(final bool) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active != 0 {
		return false
	}
	if final {
		g.stopping = true
	}
	return true
}

func (g *upgradeTraffic) enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopping {
		return false
	}
	g.active++
	return true
}

func (g *upgradeTraffic) leave() {
	g.mu.Lock()
	g.active--
	g.mu.Unlock()
}

func (g *upgradeTraffic) ingress(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !g.enter() {
			http.Error(w, "Supervisor restarting.", http.StatusServiceUnavailable)
			return
		}
		defer g.leave()
		next.ServeHTTP(w, r)
	})
}
