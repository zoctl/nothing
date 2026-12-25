package main

import (
	"bytes"
	"context"
	"net/netip"
	"strings"
	"testing"
)

func TestDNSCheck(t *testing.T) {
	const name = "primary.pg.nothing"
	for _, tc := range []struct {
		authority, resolver string
		ok                  bool
	}{{"10.0.0.1", "10.0.0.1", true}, {"10.0.0.2", "10.0.0.1", false}, {"", "", false}} {
		var out bytes.Buffer
		probe := func(_ context.Context, addr netip.AddrPort, n string, aa bool) ([]netip.Addr, error) {
			if n != name || aa != (addr.Port() == 5354) {
				t.Fatal(n, addr, aa)
			}
			ip := tc.resolver
			if aa {
				ip = tc.authority
			}
			if ip == "" {
				return nil, nil
			}
			return []netip.Addr{netip.MustParseAddr(ip)}, nil
		}
		err := checkResolvers(t.Context(), &out, []string{"-resolver", "10.0.0.53:53", name}, probe)
		if (err == nil) != tc.ok || !strings.Contains(out.String(), tc.authority) || !strings.Contains(out.String(), tc.resolver) {
			t.Fatal(out.String(), err)
		}
	}
}
