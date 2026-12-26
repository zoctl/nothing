package server

import (
	"fmt"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const waitingReports = "waiting for ingress reports"

// Retry with the new evidence, not a cleared observation clock. Otherwise a
// failure arriving during promotion would be erased by the conflict handler.
var errTrafficChanged = fmt.Errorf("ingress reports changed: %w", store.ErrConflict)

// Protected by Server.mu. Only decisions enter Raft. A new leader starts
// with neither counters nor baselines and issues new observation windows.
type canaryTraffic struct {
	latest map[string]map[string]trafficPoint // node, window
	base   map[string][]trafficPoint          // Route name, in configured ingress order
}
type trafficPoint struct {
	spec.CanaryReport
	version              uint64 // Node version
	received, continuous time.Time
}

func (t *canaryTraffic) expire(v *ctrl.View) {
	for name := range t.latest {
		if v.Nodes[name] == nil || v.Now.Sub(v.Seen[name]) > v.TTL {
			delete(t.latest, name)
		}
	}
	for name := range t.base {
		if r := v.Routes[name]; r == nil || r.Spec.CanaryMetrics == nil || r.Status.Phase != r.Spec.CanaryMetricPhase() {
			delete(t.base, name)
		}
	}
}

func (t *canaryTraffic) record(name string, version uint64, now time.Time, ttl time.Duration, reports []spec.CanaryReport) {
	old := t.latest[name]
	delete(t.latest, name)
	if len(reports) == 0 || len(reports) > spec.MaxCanaryReports {
		return
	}
	next := make(map[string]trafficPoint, len(reports))
	for _, r := range reports {
		// Leave room for 16 reporters and exact integer percentage comparisons.
		if len(r.Window) != 64 || len(r.Stream) < 16 || len(r.Stream) > 64 || r.Elapsed <= 0 || r.Requests > 1<<48 || r.Errors > r.Requests || r.Slow > r.Requests || next[r.Window].version != 0 {
			return
		}
		p := trafficPoint{CanaryReport: r, version: version, received: now, continuous: now}
		if prev := old[r.Window]; prev.version == version && prev.Stream == r.Stream && now.Sub(prev.received) <= ttl {
			if r.Elapsed <= prev.Elapsed || r.Requests < prev.Requests || r.Errors < prev.Errors || r.Slow < prev.Slow || r.Errors-prev.Errors > r.Requests-prev.Requests || r.Slow-prev.Slow > r.Requests-prev.Requests {
				continue
			}
			p.continuous = prev.continuous
		}
		next[r.Window] = p
	}
	if t.latest == nil {
		t.latest = make(map[string]map[string]trafficPoint)
	}
	t.latest[name] = next
}

// Require a fresh common baseline and at least observe between the last
// baseline receipt and the earliest end receipt. Check elapsed times on each
// ingress too, without comparing clocks across machines.
// Only the controller tick owns the baseline. A delayed approval request
// for an old window must not erase a newer window's evidence.
func (s *Server) checkTraffic(v *ctrl.View, r *spec.Route, observe time.Duration, tick bool) (reason string, failed bool) {
	m := r.Spec.CanaryMetrics
	window := spec.CanaryWindow(r)
	s.mu.Lock()
	defer s.mu.Unlock()
	t := &s.traffic
	base := t.base[r.Name]
	current := make([]trafficPoint, len(m.Ingress))
	reset := len(base) != len(current)
	var first, last time.Time
	for i, name := range m.Ingress {
		n := v.Nodes[name]
		p := t.latest[name][window]
		if n == nil || !n.Status.Ready || n.Spec.Drain || p.version == 0 || p.version != n.Version || !p.received.After(v.LeaderSince) || v.Now.Sub(p.received) > v.TTL || p.received.Before(r.Status.Since) {
			if tick {
				delete(t.base, r.Name)
			}
			return waitingReports, false
		}
		current[i] = p
		if reset || base[i].Window != window || base[i].continuous != p.continuous {
			reset = true
			continue
		}
		if base[i].received.After(first) {
			first = base[i].received
		}
		if last.IsZero() || p.received.Before(last) {
			last = p.received
		}
	}
	if r.Status.Weight == 0 { // preflight, no traffic at zero
		return "", false
	}
	const observing = "observing canary traffic"
	if reset {
		if tick {
			if t.base == nil {
				t.base = make(map[string][]trafficPoint)
			}
			t.base[r.Name] = current
		}
		return observing, false
	}
	if last.Sub(first) < observe {
		return observing, false
	}
	var count, errors, slow uint64
	for i, p := range current {
		b := base[i]
		if p.Elapsed-b.Elapsed < observe {
			return observing, false
		}
		count += p.Requests - b.Requests
		errors += p.Errors - b.Errors
		slow += p.Slow - b.Slow
	}
	if count < uint64(m.MinRequests) {
		return "waiting for minimum canary requests", false
	}
	if errors*100 > count*uint64(m.MaxErrorPercent) {
		return "canary HTTP error budget exceeded", true
	}
	// Nearest-rank p99 exceeds the threshold iff more than 1% are slow.
	if slow*100 > count {
		return "canary HTTP p99 exceeded", true
	}
	return "", false
}
