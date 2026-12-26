package diagnostic

import (
	"maps"
	"slices"

	"github.com/zoctl/nothing/internal/spec"
)

type RoleCount struct {
	Role        string `json:"role"`
	Ready       int    `json:"ready"`
	Unconfirmed int    `json:"unconfirmed"`
}

// RoleCounts counts Instances, not addresses. Keep questionable claims
// separate: ignoring a second primary can make an exact count look safe.
func RoleCounts(s *spec.Service, nodes map[string]*spec.Node, instances map[string]*spec.Instance) []RoleCount {
	var rows []RoleCount
	for _, role := range slices.Sorted(maps.Keys(s.Spec.Roles)) {
		if s.Spec.Roles[role] != nil && spec.ValidName(role, 63) == nil {
			rows = append(rows, RoleCount{Role: role})
		}
	}
	if len(rows) == 0 {
		return nil
	}
	owner := s.Ref()
	for _, in := range instances {
		if in.Owner != owner || in.Spec.Desired != spec.DesiredRun || in.Status.Phase != spec.PhaseRunning || !in.Status.Ready {
			continue
		}
		n := nodes[in.Spec.Node]
		for i := range rows {
			row := &rows[i]
			if !slices.Contains(in.Status.Roles, row.Role) {
				continue
			}
			// Scaling alone changes the generation without replacing the probes.
			p := in.Spec.Template.Roles[row.Role]
			if n == nil || !n.Status.Ready || n.Status.Version == "supervisor-only" || in.UID < s.UID || p == nil || *p != *s.Spec.Roles[row.Role] {
				row.Unconfirmed++
			} else {
				row.Ready++
			}
		}
	}
	return rows
}
