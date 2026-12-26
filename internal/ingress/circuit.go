package ingress

import (
	"context"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// A status refresh keeps the history. A new Route spec or a different
// ready instance at the same address must not inherit it.
type backendKey struct {
	route, service  string
	uid, generation uint64
	backend         spec.CanaryBackend
}

type circuit struct {
	mu        sync.Mutex
	threshold int32
	openFor   time.Duration
	failures  int32
	until     time.Time
	probing   bool
	epoch     uint64
}

type circuitTrial struct {
	c     *circuit
	epoch uint64
}

// Only skip within the already chosen Service. A failed primary isn't
// permission to increase canary traffic, even if every primary is open.
func (p *pool) pick(start uint64) (string, circuitTrial, int) {
	for skip := range p.backends {
		addr := p.backends[(start+uint64(skip))%uint64(len(p.backends))]
		if p.health != nil && !p.health[addr].healthy() {
			continue
		}
		c := p.circuits[addr]
		if c == nil {
			return addr, circuitTrial{}, skip
		}
		if trial, ok := c.begin(); ok {
			return addr, trial, skip
		}
	}
	return "", circuitTrial{}, 0
}

func (c *circuit) begin() (circuitTrial, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.until.IsZero() {
		if c.probing || time.Now().Before(c.until) {
			return circuitTrial{}, false
		}
		c.probing = true
	}
	return circuitTrial{c, c.epoch}, true
}

type circuitResult int

const (
	inconclusive circuitResult = iota
	backendOK
	backendFailed
)

// Don't blame the backend for client uploads or invalid requests.
func (t *circuitTrial) transportError(ctx context.Context, count bool) {
	if count {
		t.finish(ctx, backendFailed)
	} else {
		t.finish(ctx, inconclusive)
	}
}

func (t *circuitTrial) finish(ctx context.Context, result circuitResult) {
	c := t.c
	if c == nil {
		return
	}
	t.c = nil // an upgrade can still fail after the final headers
	if cause := context.Cause(ctx); cause != nil && cause != errBackendTimeout {
		result = inconclusive
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// A slow request that started before the circuit opened can't
	// close it or count against a recovered backend.
	if c.epoch != t.epoch {
		return
	}
	probe := c.probing
	c.probing = false
	switch result {
	case backendOK:
		c.failures = 0
		c.until = time.Time{}
	case backendFailed:
		if !probe {
			c.failures++
			if c.failures < c.threshold {
				return
			}
		}
		c.epoch++
		c.until = time.Now().Add(c.openFor)
	}
}
