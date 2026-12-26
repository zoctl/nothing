package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"slices"

	"github.com/zoctl/nothing/internal/dns"
)

func dnsCheck(ctx context.Context, out io.Writer, args []string) error {
	return checkResolvers(ctx, out, args, dns.Probe)
}

func checkResolvers(ctx context.Context, out io.Writer, args []string, probe func(context.Context, netip.AddrPort, string, bool) ([]netip.Addr, error)) error {
	fs := flag.NewFlagSet("dns-check", flag.ContinueOnError)
	auth := fs.String("authority", "127.0.0.1:5354", "agent DNS address")
	var resolvers []netip.AddrPort
	fs.Func("resolver", "recursive DNS address (repeat up to 8 times)", func(value string) error {
		addr, err := dnsEndpoint(value)
		if err != nil {
			return err
		}
		if len(resolvers) == 8 || slices.Contains(resolvers, addr) {
			return errors.New("give up to 8 distinct resolvers")
		}
		resolvers = append(resolvers, addr)
		return nil
	})
	var expected []netip.Addr
	fs.Func("expect", "expected IP address (repeat for the full set)", func(value string) error {
		ip, err := netip.ParseAddr(value)
		if err != nil || ip.Zone() != "" || ip.Is4In6() {
			return errors.New("give an IPv4 or IPv6 address without a zone or port")
		}
		expected = append(expected, ip)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return err
	}
	a, err := dnsEndpoint(*auth)
	if fs.NArg() != 1 || err != nil || len(resolvers) == 0 || slices.Contains(resolvers, a) {
		return errors.New("usage: nothing dns-check [-authority IP:PORT] -resolver IP:PORT ... [-expect IP ...] NAME")
	}
	slices.SortFunc(expected, netip.Addr.Compare)
	expected = slices.Compact(expected)
	read := func(label string, addr netip.AddrPort) ([]netip.Addr, error) {
		ips, err := probe(ctx, addr, fs.Arg(0), addr == a)
		if err != nil {
			return nil, fmt.Errorf("%s %s: %w", label, addr, err)
		}
		fmt.Fprintf(out, "%s %s: %v\n", label, addr, ips)
		return ips, nil
	}
	first, err := read("authority", a)
	if err != nil {
		return err
	}
	var failures []error
	if len(first) == 0 {
		failures = append(failures, errors.New("no DNS addresses"))
	}
	if len(expected) != 0 && !slices.Equal(first, expected) {
		failures = append(failures, fmt.Errorf("authority %s: expected %v, got %v", a, expected, first))
	}
	for _, addr := range resolvers {
		got, err := read("resolver", addr)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			failures = append(failures, err)
		} else if !slices.Equal(first, got) {
			failures = append(failures, fmt.Errorf("resolver %s: DNS address sets differ from authority", addr))
		}
	}
	// Bracket extended checks so a switch during the reads can't pass
	// just because the caches all still agree with the first answer.
	if len(expected) != 0 || len(resolvers) > 1 {
		last, err := read("authority recheck", a)
		if err != nil {
			failures = append(failures, err)
		} else if !slices.Equal(first, last) {
			failures = append(failures, errors.New("authority changed during DNS check"))
		}
	}
	return errors.Join(failures...)
}

func dnsEndpoint(value string) (netip.AddrPort, error) {
	addr, err := netip.ParseAddrPort(value)
	if err != nil || addr.Port() == 0 {
		return netip.AddrPort{}, errors.New("give IP:PORT with a nonzero port")
	}
	return netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port()), nil
}
