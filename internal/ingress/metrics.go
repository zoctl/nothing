package ingress

import (
	"crypto/rand"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func measurement(rt *spec.Route, node, primary, canary string) string {
	m := rt.Spec.CanaryMetrics
	if m == nil || !slices.Contains(m.Ingress, node) || primary != rt.Status.PrimaryBackends || canary != rt.Status.Backends {
		return ""
	}
	return spec.CanaryWindow(rt)
}

// Keep old requests attached to their original meter across watch changes.
type canaryMeter struct {
	mu        sync.Mutex
	started   time.Time
	threshold time.Duration
	report    spec.CanaryReport
}

func newCanaryMeter(window string, threshold time.Duration) *canaryMeter {
	return &canaryMeter{started: time.Now(), threshold: threshold, report: spec.CanaryReport{Window: window, Stream: rand.Text()}}
}

func (m *canaryMeter) record(failed bool, elapsed time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.report.Requests++
	if failed {
		m.report.Errors++
	}
	if elapsed > m.threshold {
		m.report.Slow++
	}
}

// CanaryReports returns a complete set or none. A partial heartbeat must
// not silently rotate which Routes can advance.
func (r *Router) CanaryReports() []spec.CanaryReport {
	r.updating.Lock()
	defer r.updating.Unlock()
	if len(r.meters) == 0 || len(r.meters) > spec.MaxCanaryReports {
		return nil
	}
	out := make([]spec.CanaryReport, 0, len(r.meters))
	for _, m := range r.meters {
		m.mu.Lock()
		report := m.report
		report.Elapsed = time.Since(m.started)
		m.mu.Unlock()
		out = append(out, report)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Window < out[j].Window })
	return out
}
