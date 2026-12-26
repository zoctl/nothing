package agent

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

// TCPRoute is local supervisor configuration, not a cluster object. Changing
// a Service or HTTP Route must never open a new port on the host.
type TCPRoute struct {
	Listen         string        `json:"listen"`
	Service        string        `json:"service"`
	Port           string        `json:"port"`
	SingleRole     string        `json:"singleRole,omitempty"`
	MaxConnections int           `json:"maxConnections,omitempty"`
	MaxAge         spec.Duration `json:"maxAge,omitempty"`
}

func validateTCP(routes []TCPRoute) error {
	if len(routes) > 16 {
		return errors.New("tcpRoutes: at most 16 listeners")
	}
	seen := map[netip.AddrPort]bool{}
	for i, r := range routes {
		ap, err := netip.ParseAddrPort(r.Listen)
		loopback := ap.Addr().String() == "127.0.0.1" || ap.Addr() == netip.IPv6Loopback()
		dynamic := ap.Port() >= ctrl.PortMin && ap.Port() <= ctrl.PortMax
		switch {
		case err != nil || ap.String() != r.Listen || !loopback || ap.Port() < 1024 || dynamic || seen[ap]:
			return fmt.Errorf("tcpRoutes[%d]: listen needs a distinct 127.0.0.1 or [::1] port above 1023 outside the dynamic range", i)
		case spec.ValidName(r.Service, 50) != nil || spec.ValidName(r.Port, 15) != nil || r.SingleRole != "" && spec.ValidName(r.SingleRole, 63) != nil:
			return fmt.Errorf("tcpRoutes[%d]: need a Service, named port and valid optional singleRole", i)
		case r.MaxConnections < 0 || r.MaxConnections > 1024 || r.MaxAge != 0 && (r.MaxAge.D() < time.Second || r.MaxAge.D() > 24*time.Hour):
			return fmt.Errorf("tcpRoutes[%d]: maxConnections up to 1024 and maxAge from 1s to 24h", i)
		}
		seen[ap] = true
	}
	return nil
}

type tcpTarget struct {
	addr     netip.AddrPort
	name     string
	uid      uint64
	since    time.Time
	restarts int
}

type tcpProxy struct {
	route   TCPRoute
	dial    func(context.Context, string, string) (net.Conn, error)
	mu      sync.Mutex
	targets []tcpTarget
	until   time.Time
	next    uint64
}

type tcpProxies []*tcpProxy

func (ps tcpProxies) update(nodes []*spec.Node, instances []*spec.Instance, confirmed time.Time) {
	ips := make(map[string]netip.Addr, len(nodes))
	for _, n := range nodes {
		if ip, err := netip.ParseAddr(n.Status.IP); err == nil && n.Status.Ready && ip.Zone() == "" && ip.Unmap().IsGlobalUnicast() {
			ips[n.Name] = ip.Unmap()
		}
	}
	for _, p := range ps {
		r := p.route
		var targets []tcpTarget
		holders := 0
		for _, in := range instances {
			if in.Owner != spec.KindService+"/"+r.Service || in.Spec.Desired != spec.DesiredRun || !in.Status.Ready || in.Status.Phase != spec.PhaseRunning {
				continue
			}
			if r.SingleRole != "" {
				if !slices.Contains(in.Status.Roles, r.SingleRole) {
					continue
				}
				// Count conflicting claims even on nodes with no usable endpoint.
				holders++
			}
			ip, port := ips[in.Spec.Node], in.Spec.Ports[r.Port]
			if !ip.IsValid() || port < 1 || port > 65535 || in.UID == 0 || in.Spec.PreviewUID != 0 {
				continue
			}
			targets = append(targets, tcpTarget{addr: netip.AddrPortFrom(ip, uint16(port)), name: in.Name,
				uid: in.UID, since: in.Status.ReadySince, restarts: in.Status.Restarts})
		}
		if r.SingleRole != "" && holders != 1 {
			targets = nil
		}
		// Watch order need not be stable between picks.
		slices.SortFunc(targets, func(a, b tcpTarget) int { return cmp.Compare(a.name, b.name) })
		p.mu.Lock()
		p.targets, p.until = targets, confirmed.Add(15*time.Second)
		p.mu.Unlock()
	}
}

func (p *tcpProxy) pick() (tcpTarget, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !time.Now().Before(p.until) || len(p.targets) == 0 {
		return tcpTarget{}, false
	}
	target := p.targets[p.next%uint64(len(p.targets))]
	p.next++
	return target, true
}

func (p *tcpProxy) current(target tcpTarget) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return time.Now().Before(p.until) && slices.Contains(p.targets, target)
}

func (p *tcpProxy) serve(ctx context.Context, ln net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	var sessions sync.WaitGroup
	defer sessions.Wait()
	defer cancel()
	context.AfterFunc(ctx, func() { ln.Close() })
	slots := make(chan struct{}, cmp.Or(p.route.MaxConnections, 64))
	var delay time.Duration
	for {
		client, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Don't stop the supervisor and its workloads over a transient
			// accept error (notably descriptor exhaustion).
			if e, ok := err.(net.Error); ok && e.Temporary() {
				delay = min(time.Second, max(5*time.Millisecond, delay*2))
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(delay):
					continue
				}
			}
			return err
		}
		delay = 0
		select {
		case slots <- struct{}{}:
			sessions.Go(func() {
				defer func() { <-slots }()
				defer client.Close()
				p.forward(ctx, client)
			})
		default:
			client.Close()
		}
	}
}

func (p *tcpProxy) forward(ctx context.Context, client net.Conn) {
	target, ok := p.pick()
	if !ok {
		return
	}
	session, stop := context.WithTimeout(ctx, cmp.Or(p.route.MaxAge.D(), time.Hour))
	defer stop()
	dialing, cancel := context.WithTimeout(session, 3*time.Second)
	backend, err := p.dial(dialing, "tcp", target.addr.String())
	cancel()
	if err != nil {
		return
	}
	defer backend.Close()
	// A watch may have removed or replaced the instance during the dial.
	if session.Err() != nil || !p.current(target) {
		return
	}
	defer context.AfterFunc(session, func() { client.Close(); backend.Close() })()
	var pumps sync.WaitGroup
	copyTo := func(dst, src net.Conn) {
		if _, err := io.Copy(dst, src); err == nil {
			// EOF can end a request that still needs a reply.
			if w, ok := dst.(interface{ CloseWrite() error }); ok && w.CloseWrite() == nil {
				return
			}
		}
		stop()
	}
	pumps.Go(func() { copyTo(backend, client) })
	copyTo(client, backend)
	pumps.Wait()
}
