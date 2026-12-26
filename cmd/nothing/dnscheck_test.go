package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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

func TestDNSCheckSwitch(t *testing.T) {
	const name = "primary.pg.nothing"
	const one = "-resolver=10.0.0.53:53"
	const two = "-resolver=10.0.0.54:53"
	const expect = "-expect=10.0.0.12"
	current := []netip.Addr{netip.MustParseAddr("10.0.0.12")}
	old := []netip.Addr{netip.MustParseAddr("10.0.0.11")}
	dual := []netip.Addr{current[0], netip.MustParseAddr("2001:db8::12")}
	for _, tc := range []struct {
		name    string
		args    []string
		answers [][]netip.Addr // nil simulates a read error
		want    []string
	}{
		{"simple", []string{one}, [][]netip.Addr{current, current}, nil},
		{"stale agreement", []string{one, expect}, [][]netip.Addr{old, old, old}, []string{"expected [10.0.0.12]"}},
		{"extra", []string{one, expect}, [][]netip.Addr{dual, dual, dual}, []string{"expected [10.0.0.12]"}},
		{"dual stack", []string{one, two, "-expect=2001:db8::12", expect, expect}, [][]netip.Addr{dual, dual, dual, dual}, nil},
		{"switch", []string{one, two}, [][]netip.Addr{old, old, old, current}, []string{"authority changed"}},
		{"failed recheck", []string{one, expect}, [][]netip.Addr{current, current, nil}, []string{"authority recheck", "timeout"}},
		{"both fail", []string{one, two}, [][]netip.Addr{dual, nil, current, dual}, []string{"resolver 10.0.0.53:53: timeout", "resolver 10.0.0.54:53: DNS address sets differ"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			calls := 0
			probe := func(_ context.Context, addr netip.AddrPort, n string, aa bool) ([]netip.Addr, error) {
				wantAuth := calls == 0 || len(tc.answers) > 2 && calls == len(tc.answers)-1
				if n != name || calls >= len(tc.answers) || aa != wantAuth || aa != (addr.Port() == 5354) {
					t.Fatalf("unexpected probe %d: %s %s aa=%t", calls, n, addr, aa)
				}
				answer := tc.answers[calls]
				calls++
				if answer == nil {
					return nil, errors.New("timeout")
				}
				return answer, nil
			}
			err := checkResolvers(t.Context(), &out, append(tc.args, name), probe)
			if calls != len(tc.answers) || (err == nil) != (tc.want == nil) {
				t.Fatalf("%d probes: %v\n%s", calls, err, &out)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("want %q in %v", want, err)
				}
			}
		})
	}
}

func TestDNSCheckFlags(t *testing.T) {
	const rec = "-resolver=10.0.0.53:53"
	probe := func(context.Context, netip.AddrPort, string, bool) ([]netip.Addr, error) {
		t.Fatal("invalid arguments reached DNS")
		return nil, nil
	}
	var tooMany []string
	for i := 1; i <= 9; i++ {
		tooMany = append(tooMany, fmt.Sprintf("-resolver=10.0.0.%d:53", i))
	}
	for _, args := range [][]string{
		tooMany,
		{}, {rec, rec}, {rec, "-resolver=[::ffff:10.0.0.53]:53"}, {rec, "-resolver=127.0.0.1:5354"},
		{rec, "-resolver=10.0.0.54:0"}, {rec, "-expect=10.0.0.12:53"}, {rec, "-expect=fe80::1%eth0"},
		{rec, "-expect="}, {rec, "-expect=old"}, {rec, "-expect=::ffff:10.0.0.12"},
	} {
		if err := checkResolvers(t.Context(), new(bytes.Buffer), append(args, "primary.pg.nothing"), probe); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}
