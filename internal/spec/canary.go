package spec

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"time"
)

type CanaryStep struct {
	Weight  int      `json:"weight"`
	Observe Duration `json:"observe,omitempty"`
	Manual  bool     `json:"manual,omitempty"`
}

type CanaryMetrics struct {
	Ingress          []string `json:"ingress"`
	MinRequests      int32    `json:"minRequests"`
	MaxErrorPercent  int      `json:"maxErrorPercent"`
	MaxP99           Duration `json:"maxP99"`
	ProgressDeadline Duration `json:"progressDeadline,omitempty"`
}

func (m *CanaryMetrics) validate(r *RouteSpec) error {
	if r.GRPC || len(r.CanarySteps) == 0 || r.CanarySteps[0].Observe == 0 {
		return errors.New("canaryMetrics needs an HTTP canary step with observe")
	}
	if len(m.Ingress) == 0 || len(m.Ingress) > 16 {
		return errors.New("canaryMetrics requires 1 to 16 ingress nodes")
	}
	seen := map[string]bool{}
	for _, n := range m.Ingress {
		if ValidName(n, 63) != nil || seen[n] {
			return errors.New("canaryMetrics.ingress needs distinct node names")
		}
		seen[n] = true
	}
	if m.MinRequests < 1 || m.MaxErrorPercent < 0 || m.MaxErrorPercent > 99 {
		return errors.New("canaryMetrics needs positive minRequests and maxErrorPercent from 0 to 99")
	}
	if m.MaxP99 <= 0 || r.Limits == nil || r.Limits.BackendTimeout < m.MaxP99 {
		return errors.New("canaryMetrics needs positive maxP99 no longer than limits.backendTimeout")
	}
	remaining := m.ProgressDeadline
	if remaining != 0 && r.CanarySteps[len(r.CanarySteps)-1].Observe == 0 {
		return errors.New("canaryMetrics.progressDeadline requires observe at 100")
	}
	for _, s := range r.CanarySteps {
		if m.ProgressDeadline != 0 {
			// Subtract rather than sum: several large observations can overflow.
			if remaining <= s.Observe {
				return errors.New("canaryMetrics.progressDeadline must exceed all observe durations combined")
			}
			remaining -= s.Observe
		}
		if s.Observe != 0 && s.Observe < r.Limits.BackendTimeout {
			return errors.New("canaryMetrics needs observe at least as long as limits.backendTimeout")
		}
	}
	return nil
}

// A distinct phase from the outset keeps older leaders from promoting a
// plan at cutover before checking the final observation window.
func (r *RouteSpec) CanaryMetricPhase() string {
	if r.CanaryMetrics == nil {
		return ""
	}
	if r.CanaryMetrics.ProgressDeadline > 0 {
		return "timed"
	}
	if steps := r.CanarySteps; len(steps) > 0 && steps[len(steps)-1].Observe > 0 {
		return "verifying"
	}
	return "measuring"
}

// CanaryWindow identifies the exact observation acknowledged by an ingress.
// An approval offer or change of hold reason doesn't restart its counters.
func CanaryWindow(r *Route) string {
	s := r.Status
	if r.Spec.CanaryMetrics == nil || s.Phase != r.Spec.CanaryMetricPhase() || s.Generation != r.Generation || s.MetricTerm == 0 || s.Since.IsZero() || s.Backends == "" || s.PrimaryBackends == "" {
		return ""
	}
	// Routes created in one batch share a UID and can use the same pools.
	h := sha256.New()
	fmt.Fprintf(h, "%q %d %d %d %d %s %s %s", r.Name, r.UID, r.Generation, s.MetricTerm, s.Weight, s.Since.UTC().Format(time.RFC3339Nano), s.PrimaryBackends, s.Backends)
	return fmt.Sprintf("%x", h.Sum(nil))
}

// Bound the heartbeat separately from the number of Routes in a watch.
const MaxCanaryReports = 128

type CanaryReport struct {
	Window   string        `json:"window"`
	Stream   string        `json:"stream"`
	Elapsed  time.Duration `json:"elapsed"`
	Requests uint64        `json:"requests"`
	Errors   uint64        `json:"errors"`
	Slow     uint64        `json:"slow"`
}

type ServiceRevision struct {
	UID        uint64 `json:"uid"`
	Generation uint64 `json:"generation"`
}

type RouteStatus struct {
	Generation      uint64          `json:"generation,omitempty"`
	Primary         ServiceRevision `json:"primary,omitzero"`
	Canary          ServiceRevision `json:"canary,omitzero"`
	Phase           string          `json:"phase,omitempty"`
	Weight          int             `json:"weight,omitempty"`
	Awaiting        int             `json:"awaiting,omitempty"` // next weight requiring approval
	GateTerm        uint64          `json:"gateTerm,omitempty"`
	MetricTerm      uint64          `json:"metricTerm,omitempty"`
	Since           time.Time       `json:"since,omitzero"`
	Deadline        time.Time       `json:"deadline,omitzero"`
	Backends        string          `json:"backends,omitempty"`
	PrimaryBackends string          `json:"primaryBackends,omitempty"`
	Reason          string          `json:"reason,omitempty"`
}

// ChecksCutover keeps HTTP checks active at 100% until promotion.
func (s RouteStatus) ChecksCutover() bool {
	return s.Phase == "verifying" || s.Phase == "timed"
}

// CanaryTraffic never infers permission to send traffic from a plan alone.
func CanaryTraffic(r *Route) (int, string) {
	if len(r.Spec.CanarySteps) == 0 {
		return r.Spec.CanaryPercent, ""
	}
	s := r.Status
	if s.Generation != r.Generation || s.Phase == "" {
		return 0, "inactive"
	}
	metricPhase := r.Spec.CanaryMetricPhase()
	measuring := s.Phase == metricPhase
	if metricPhase != "" && !measuring && s.Phase != "promoted" && s.Phase != "rolledBack" {
		return 0, "inactive"
	}
	if s.Phase == "rolledBack" || s.Phase == "waiting" || ((s.Phase == "gated" || measuring) && s.Weight == 0) {
		return 0, s.Phase
	}
	observing := s.Phase == "observing" || s.Phase == "gated" || measuring
	full := s.Phase == "promoted" || measuring && s.ChecksCutover()
	if s.Backends != "" && (observing && s.Weight > 0 && s.Weight < 100 || full && s.Weight == 100) {
		for _, step := range r.Spec.CanarySteps {
			if step.Weight == s.Weight {
				return s.Weight, s.Phase
			}
		}
	}
	return 0, "inactive"
}

// A watch can see new instances before the leader can withdraw a split.
// Bind traffic to the exact ready canary backends observed by the leader.
type CanaryBackend struct {
	Name       string
	UID        uint64
	ReadySince time.Time
	IP         string
	Port       int
}

func CanarySet(backends []CanaryBackend) string {
	sort.Slice(backends, func(i, j int) bool { return backends[i].Name < backends[j].Name })
	h := sha256.New()
	for _, b := range backends {
		fmt.Fprintf(h, "%q %d %s %q %d\n", b.Name, b.UID, b.ReadySince.UTC().Format(time.RFC3339Nano), b.IP, b.Port)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}
