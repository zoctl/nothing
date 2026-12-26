package ingress

import (
	"context"
	"net/http"
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Don't keep sending background requests to an old address indefinitely
// without a table refresh. This bounds reuse, not the age of server data.
const probeTableTTL = 90 * time.Second

// A new TLS transport means the trust roots, client identity or server
// name changed. The old connection's success says nothing about the new one.
type probeKey struct {
	backendKey
	transport *http.Transport
}

type healthProbe struct {
	ctx         context.Context
	cancel      context.CancelFunc
	tableUntil  atomic.Pointer[time.Time]
	passedUntil atomic.Pointer[time.Time]
}

func (p *healthProbe) healthy() bool {
	if p == nil {
		return false
	}
	until := p.passedUntil.Load()
	now := time.Now()
	return until != nil && now.Before(*until) && now.Before(*p.tableUntil.Load()) && p.ctx.Err() == nil
}

// Called only by Update. Don't hold the table lock over network I/O.
func (r *Router) probeFor(next map[probeKey]*healthProbe, id backendKey, h spec.RouteHealth, host, addr string, pool *pool, until *time.Time) *healthProbe {
	tr, _ := pool.rt.(*http.Transport)
	key := probeKey{id, tr}
	if p := next[key]; p != nil {
		return p
	}
	if p := r.probes[key]; p != nil {
		if time.Now().Before(*p.tableUntil.Load()) {
			p.tableUntil.Store(until)
			next[key] = p
			return p
		}
		p.cancel()
	}
	ip, err := netip.ParseAddr(id.backend.IP)
	if r.cfg.HealthContext == nil || err != nil || ip.Zone() != "" || h.Every.D() < time.Second || h.Timeout <= 0 {
		return nil
	}
	ctx, cancel := context.WithCancel(r.cfg.HealthContext)
	p := &healthProbe{ctx: ctx, cancel: cancel}
	p.tableUntil.Store(until)
	next[key] = p
	if r.probeSlots == nil {
		r.probeSlots = make(chan struct{}, 32)
	}
	go p.run(r.probeSlots, h, host, pool.scheme+"://"+addr+h.Path, pool.rt)
	return p
}

func (p *healthProbe) run(slots chan struct{}, h spec.RouteHealth, host, target string, rt http.RoundTripper) {
	for {
		select {
		case <-p.ctx.Done():
			return
		case slots <- struct{}{}:
		}
		start := time.Now()
		expires := start.Add(h.Timeout.D())
		if limit := *p.tableUntil.Load(); limit.Before(expires) {
			expires = limit
		}
		ok := checkBackend(p.ctx, expires, host, target, rt)
		<-slots
		if ok {
			// A delayed or starved check must not leave an old pass usable.
			until := start.Add(h.Every.D() + h.Timeout.D())
			p.passedUntil.Store(&until)
		} else {
			p.passedUntil.Store(nil)
		}
		select {
		case <-p.ctx.Done():
			return
		case <-time.After(time.Until(start.Add(h.Every.D()))):
		}
	}
}

func checkBackend(parent context.Context, deadline time.Time, host, target string, rt http.RoundTripper) bool {
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	if ctx.Err() != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return false
	}
	req.Host = host
	// Check a fresh dial and handshake, not a previous instance's pooled
	// connection. RoundTrip doesn't follow redirects or send client cookies.
	if tr, ok := rt.(*http.Transport); ok {
		one := &singleWrite{transport: tr}
		defer one.close()
		rt = one
	}
	res, err := rt.RoundTrip(req)
	if err != nil {
		return false
	}
	res.Body.Close()
	return res.StatusCode >= 200 && res.StatusCode < 300 && ctx.Err() == nil && time.Now().Before(deadline)
}
