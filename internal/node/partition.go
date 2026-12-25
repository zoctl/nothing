package node

import (
	"context"
	"errors"
	"maps"
	"path/filepath"
	"time"
)

// A partition deadline belongs to one runner, not to a name or to the
// connection. The watch can be stuck in a request when the timer fires.
// All accesses are under Agent.mu.
type partition struct {
	until  time.Time
	timer  *time.Timer
	cancel context.CancelFunc
}

func (a *Agent) guard(ctx context.Context, r *runner, until time.Time) context.Context {
	ctx, cancel := context.WithCancel(ctx)
	p := &partition{until: until, cancel: cancel}
	a.partitions[r] = p
	p.timer = time.AfterFunc(time.Until(until), func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		// A reset can race an already queued callback.
		if a.partitions[r] != p || time.Now().Before(p.until) || r.isStopped() {
			return
		}
		select {
		case <-r.done:
			return
		default:
		}
		// Like a template change this isn't a terminal instance status.
		// Withdraw readiness and roles even if probes are still running.
		const why = "leader assignment timed out"
		r.mu.Lock()
		r.again, r.leaving = true, true
		r.status.Ready, r.status.Roles, r.status.Message = false, nil, why
		st := r.status
		st.Tasks = maps.Clone(st.Tasks)
		r.mu.Unlock()
		r.stop(why)
		cancel() // interrupt preparation and restart backoff too
		a.reportLocked(r.name, r.uid, st)
		a.cfg.Logf("%s: %s, stopping", r.name, why)
	})
	return ctx
}

func (p *partition) confirm(until time.Time) {
	// A late answer can't undo expiry, even if the timer hasn't run yet.
	if time.Now().Before(p.until) && until.After(p.until) {
		p.until = until
		p.timer.Reset(time.Until(until))
	}
}

// A task may be inside Cleanup or building its command when the deadline
// passes. Check at the runtime boundary on every start, including sidecars
// and restarts. A runner owns its directory until all its tasks have ended.
type checkedRuntime struct {
	Runtime
	agent *Agent
}

func (rt checkedRuntime) Start(l *launch) (*handle, error) {
	a := rt.agent
	a.mu.Lock()
	r := a.runners[filepath.Base(l.Dir)]
	p := a.partitions[r]
	blocked := p != nil && (r.isStopped() || !time.Now().Before(p.until))
	a.mu.Unlock()
	if blocked {
		return nil, errors.New("no current leader assignment")
	}
	return rt.Runtime.Start(l)
}
