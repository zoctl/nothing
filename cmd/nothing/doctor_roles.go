package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

type expectedRole struct {
	Service string `json:"service"`
	diagnostic.RoleCount
	Expected int  `json:"expected"`
	Defined  bool `json:"defined"`
}

type expectedRoles []expectedRole

func (checks *expectedRoles) parse(value string) error {
	key, count, _ := strings.Cut(value, "=")
	role, service, _ := strings.Cut(key, ".")
	n, err := strconv.ParseUint(count, 10, 31)
	if err != nil || spec.ValidName(role, 63) != nil || spec.ValidName(service, 50) != nil {
		return errors.New("expected ROLE.SERVICE=N with a nonnegative count")
	}
	for _, c := range *checks {
		if c.Service == service && c.Role == role {
			return errors.New("duplicate role count")
		}
	}
	*checks = append(*checks, expectedRole{Service: service, RoleCount: diagnostic.RoleCount{Role: role}, Expected: int(n)})
	return nil
}

func (r *doctorReport) checkRoles(services map[string]*spec.Service, nodes map[string]*spec.Node, instances map[string]*spec.Instance) {
	counts := map[string][]diagnostic.RoleCount{}
	for i := range r.Roles {
		c := &r.Roles[i]
		if s := services[c.Service]; s != nil {
			if _, ok := counts[c.Service]; !ok {
				counts[c.Service] = diagnostic.RoleCounts(s, nodes, instances)
			}
			for _, row := range counts[c.Service] {
				if row.Role == c.Role {
					c.RoleCount = row
					c.Defined = true
					break
				}
			}
		}
		object := spec.KindService + "/" + c.Service
		if !c.Defined {
			r.add("role", object, c.Role+": service or role not configured")
		} else if c.Ready != c.Expected || c.Unconfirmed != 0 {
			r.add("role", object, fmt.Sprintf("%s: %d ready, %d unconfirmed, want %d ready", c.Role, c.Ready, c.Unconfirmed, c.Expected))
		}
	}
}
