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
	rec := fs.String("resolver", "", "recursive DNS address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	a, errA := netip.ParseAddrPort(*auth)
	b, errB := netip.ParseAddrPort(*rec)
	if fs.NArg() != 1 || errA != nil || errB != nil || a.Port() == 0 || b.Port() == 0 || a == b {
		return errors.New("usage: nothing dns-check [-authority IP:PORT] -resolver IP:PORT NAME")
	}
	want, err := probe(ctx, a, fs.Arg(0), true)
	if err != nil {
		return fmt.Errorf("authority %s: %w", a, err)
	}
	fmt.Fprintf(out, "authority %s: %v\n", a, want)
	got, err := probe(ctx, b, fs.Arg(0), false)
	if err != nil {
		return fmt.Errorf("resolver %s: %w", b, err)
	}
	fmt.Fprintf(out, "resolver %s: %v\n", b, got)
	if !slices.Equal(want, got) {
		return errors.New("DNS address sets differ")
	}
	if len(want) == 0 {
		return errors.New("no DNS addresses")
	}
	return nil
}
