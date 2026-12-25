package spec

import (
	"crypto/sha256"
	"fmt"
	"sort"
	"time"
)

type CanaryStep struct {
	Weight  int      `json:"weight"`
	Observe Duration `json:"observe,omitempty"`
	Manual  bool     `json:"manual,omitempty"`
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
	Since           time.Time       `json:"since,omitzero"`
	Backends        string          `json:"backends,omitempty"`
	PrimaryBackends string          `json:"primaryBackends,omitempty"`
	Reason          string          `json:"reason,omitempty"`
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
	if s.Phase == "rolledBack" || s.Phase == "waiting" || (s.Phase == "gated" && s.Weight == 0) {
		return 0, s.Phase
	}
	if s.Backends != "" {
		for _, step := range r.Spec.CanarySteps {
			if step.Weight == s.Weight && ((s.Phase == "observing" || s.Phase == "gated") && s.Weight > 0 && s.Weight < 100 || s.Phase == "promoted" && s.Weight == 100) {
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
