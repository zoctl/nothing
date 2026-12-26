package ingress

import (
	"errors"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

var errBackendTimeout = errors.New("ingress backend timeout")

// Keep the gate across watches. A heartbeat or a canary step must not
// refill the bucket or forget streams still using a slot.
type routeGate struct {
	uid            uint64
	mu             sync.Mutex
	rate, capacity int64
	maxActive      int32
	active         int64
	last           time.Time
	credit         int64
}

// Count in billionths of a request so frequent arrivals don't lose
// fractional refills. Both the burst and rate fit in positive int32.
const requestCost = int64(time.Second)

func gateFor(old *routeGate, uid uint64, l spec.RouteLimits) *routeGate {
	capacity := int64(max(l.Burst, 1)) * requestCost
	rate := int64(l.RequestsPerSecond)
	if old == nil || old.uid != uid {
		return &routeGate{uid: uid, rate: rate, capacity: capacity, maxActive: l.MaxInFlight, credit: capacity}
	}
	old.mu.Lock()
	defer old.mu.Unlock()
	if old.rate != rate || old.capacity != capacity {
		// Don't credit the idle time before an edit at the new rate.
		if old.rate == 0 {
			old.credit = capacity
		} else {
			old.refill()
			old.credit = min(capacity, old.credit)
		}
		old.rate, old.capacity = rate, capacity
	}
	old.maxActive = l.MaxInFlight
	return old
}

func (g *routeGate) refill() {
	now := time.Now()
	elapsed := now.Sub(g.last).Nanoseconds()
	g.last = now
	// Saturate before multiplying a long idle interval by the rate.
	if elapsed >= (g.capacity-g.credit+g.rate-1)/g.rate {
		g.credit = g.capacity
	} else {
		g.credit += elapsed * g.rate
	}
}

func (g *routeGate) enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.maxActive > 0 && g.active >= int64(g.maxActive) {
		return false
	}
	if g.rate > 0 {
		g.refill()
		if g.credit < requestCost {
			return false
		}
		g.credit -= requestCost
	}
	g.active++
	return true
}

func (g *routeGate) leave() {
	g.mu.Lock()
	g.active--
	g.mu.Unlock()
}
