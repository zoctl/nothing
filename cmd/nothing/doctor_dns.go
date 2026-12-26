package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/spec"
)

const roleUsage = "--dns-role ROLE.SERVICE.ZONE [-authority IP:PORT] -resolver IP:PORT ..."

type doctorRole struct {
	dnsTargets
	name, role, service string
	probe               dnsProbe
}

type roleReport struct {
	Name      string `json:"name"`
	Resolvers int    `json:"resolvers"`
	Matched   int    `json:"matched"`
}

func (d *doctorRole) flags(fs *flag.FlagSet) {
	d.dnsTargets.flags(fs)
	fs.Func("dns-role", "check one single-holder ROLE.SERVICE.ZONE against reported instances", func(value string) error {
		name := strings.ToLower(strings.TrimSuffix(value, "."))
		labels := strings.Split(name, ".")
		if d.name != "" || len(name) > 253 || len(labels) < 3 || labels[1] == "node" || len(labels[1]) > 50 {
			return errors.New("give one ROLE.SERVICE.ZONE outside the node namespace")
		}
		for _, label := range labels {
			if err := spec.ValidName(label, 63); err != nil {
				return err
			}
		}
		d.name, d.role, d.service = name, labels[0], labels[1]
		return nil
	})
}

func (d *doctorRole) validate() error {
	if d.name != "" {
		return d.dnsTargets.validate()
	}
	if len(d.resolvers) != 0 || d.authority.IsValid() {
		return errors.New("give --dns-role with DNS endpoints")
	}
	return nil
}

func (d doctorRole) check(ctx context.Context, r *doctorReport, caughtUp bool, nodes map[string]*spec.Node, services map[string]*spec.Service, instances map[string]*spec.Instance) {
	r.DNS = &roleReport{Name: d.name, Resolvers: len(d.resolvers)}
	finding := func(detail string) { r.add("dns", "Service/"+d.service, detail) }
	if !caughtUp {
		finding("cannot verify role without Raft catch-up")
		return
	}
	s := services[d.service]
	if s == nil || s.Spec.Roles[d.role] == nil {
		finding("service or role not configured")
		return
	}
	holder := dns.SingleRoleNode(d.role+"."+d.service, instances)
	if holder == "" {
		finding("missing or ambiguous role holder")
		return
	}
	n := nodes[holder]
	if n == nil || !n.Status.Ready {
		finding("role holder has no ready node")
		return
	}
	// DNS checks name collisions, but its watch doesn't include the Service.
	// Require one confirmed claim against the current Service as well.
	want := diagnostic.RoleCount{Role: d.role, Ready: 1}
	if !slices.Contains(diagnostic.RoleCounts(s, nodes, instances), want) {
		finding("unconfirmed role holder")
		return
	}
	ip, err := netip.ParseAddr(n.Status.IP)
	if err != nil || ip.Unmap().IsUnspecified() || ip.Zone() != "" {
		finding("role holder has no usable node address")
		return
	}
	// Compare every answer to the reported holder, not to another cache.
	// Keep wire errors and addresses out of both doctor formats.
	matches := func(label string, endpoint netip.AddrPort) bool {
		ips, err := d.probe(ctx, endpoint, d.name, endpoint == d.authority)
		if err != nil {
			finding(label + " lookup failed")
		} else if len(ips) != 1 || ips[0] != ip.Unmap() {
			finding(label + " answer differs from role holder")
		} else {
			return true
		}
		return false
	}
	matches("authority", d.authority)
	for i, addr := range d.resolvers {
		if ctx.Err() != nil {
			return
		}
		if matches(fmt.Sprintf("resolver %d", i+1), addr) {
			r.DNS.Matched++
		}
	}
	if ctx.Err() == nil {
		matches("authority recheck", d.authority)
	}
}
