package ctrl

import "github.com/zoctl/nothing/internal/spec"

// DomainRisk gives the lowest immediate availability across single-domain
// losses. The worst domain need not be the same for two Services, or Raft.
type DomainRisk struct {
	Object    string `json:"object"`
	Remaining int    `json:"remaining"`
	Required  int    `json:"required"`
}

type DomainReport struct {
	Domains   int          `json:"domains"`
	Unlabeled int          `json:"unlabeled"`
	Services  int          `json:"services"`
	Risks     []DomainRisk `json:"risks"`
}

// DomainLoss counts voters and ready copies, not replacements. Pass the
// uniquely matched ready voter nodes and quorum from full membership.
// Subtract the largest group for each object instead of simulating placement
// once per label value. Never assume an unlabeled node survives the loss.
func (v *View) DomainLoss(key string, voters []string, quorum int) DomainReport {
	var report DomainReport
	group := make(map[string]string, len(v.Nodes))
	seen := make(map[string]bool)
	held := v.maintenanceRisks()
	for name, n := range v.Nodes {
		if !n.Status.Ready {
			continue
		}
		d := NodeLabels(n)[key]
		if d == "" {
			report.Unlabeled++
			continue
		}
		seen[d] = true
		if !held[name] {
			group[name] = d
		}
	}
	report.Domains = len(seen)
	counts := make(map[string]int)
	total, largest := 0, 0
	add := func(node string) {
		if d := group[node]; d != "" {
			counts[d]++
			largest = max(largest, counts[d])
			total++
		}
	}
	check := func(object string, floor int) {
		if left := total - largest; left < floor {
			report.Risks = append(report.Risks, DomainRisk{object, left, floor})
		}
		clear(counts)
		total, largest = 0, 0
	}
	for _, name := range voters {
		add(name)
	}
	check("Raft", quorum)
	for _, name := range sorted(v.Services) {
		s := v.Services[name]
		if s.Spec.Every || s.Spec.ReplicaCount() == 0 {
			continue
		}
		report.Services++
		_, _, minReady := s.Spec.RolloutPolicy()
		b := budget{service: s, minReady: minReady}
		for _, in := range v.owned(s.Ref()) {
			if in.Status.Phase == spec.PhaseRunning && b.protects(v, in) {
				add(in.Spec.Node)
			}
		}
		check(s.Ref(), max(1, s.Spec.MinAvailable))
	}
	return report
}
