package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Only an explicit Route spec change can start a plan. Pin both revisions
// before exposing even the first step, including while waiting for readiness.
func (s *Server) armCanaries(ops []store.Op) error {
	for _, op := range ops {
		o := op.Object
		if o.Kind != spec.KindRoute {
			continue
		}
		var route spec.RouteSpec
		if err := json.Unmarshal(o.Spec, &route); err != nil {
			return err
		}
		generation := uint64(1)
		if cur := s.store.Get(o.Kind, o.Name); cur != nil {
			if s.sameSpec(cur, o) {
				continue
			}
			generation = cur.Generation + 1
		}
		if len(route.CanarySteps) == 0 {
			if generation > 1 {
				o.Status = json.RawMessage(`{}`)
			}
			continue
		}
		st := spec.RouteStatus{Generation: generation, Phase: "waiting"}
		for name, pin := range map[string]*spec.ServiceRevision{route.Service: &st.Primary, route.CanaryService: &st.Canary} {
			cur := s.store.Get(spec.KindService, name)
			if cur == nil {
				return fmt.Errorf("%s: deploy Service/%s before canarySteps", o.Ref(), name)
			}
			svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](cur)
			if err != nil || svc.Spec.Every || svc.Spec.ReplicaCount() < 1 || svc.Spec.Ready == nil || !slices.ContainsFunc(svc.Spec.Ports, func(p spec.Port) bool { return p.Name == route.Port }) {
				return fmt.Errorf("%s: canarySteps need a fixed-size Service/%s with a readiness probe and port %s", o.Ref(), name, route.Port)
			}
			for _, other := range ops {
				if other.Object.Ref() == cur.Ref() && !s.sameSpec(cur, other.Object) {
					return fmt.Errorf("%s: change %s separately before canarySteps", o.Ref(), cur.Ref())
				}
			}
			*pin = spec.ServiceRevision{UID: cur.UID, Generation: cur.Generation}
		}
		o.Status, _ = json.Marshal(st)
	}
	return nil
}

type canarySample struct {
	revision       spec.ServiceRevision
	version        uint64
	read           *store.RolloutRead
	ready, pending bool
	backends       string
}

func samplePool(v *ctrl.View, name, port string) canarySample {
	svc := v.Services[name]
	if svc == nil {
		return canarySample{}
	}
	c := canarySample{revision: spec.ServiceRevision{UID: svc.UID, Generation: svc.Generation}, version: svc.Version}
	current := *svc
	current.Status, c.read = v.ObserveRollout(svc)
	c.pending = pendingHeartbeat(v, c.read)
	if !spec.RolloutReady(&current) {
		return c
	}
	var set []spec.CanaryBackend
	for id := range c.read.Instances {
		in := v.Instances[id]
		if in.Spec.Desired != spec.DesiredRun || in.Status.Terminal() {
			continue
		}
		n := v.Nodes[in.Spec.Node]
		// An old instance of a deleted Service can share its replacement's
		// generation and owner name, but not its creation index.
		if in.UID < svc.UID || in.Status.Phase != spec.PhaseRunning || in.Spec.Ports[port] <= 0 || n == nil || n.Status.IP == "" || n.Spec.Drain {
			return c
		}
		set = append(set, spec.CanaryBackend{Name: id, UID: in.UID, ReadySince: in.Status.ReadySince, IP: n.Status.IP, Port: in.Spec.Ports[port]})
	}
	c.ready = true
	c.backends = spec.CanarySet(set)
	return c
}

func advanceCanary(v *ctrl.View, r *spec.Route, primary, canary canarySample) spec.RouteStatus {
	st := r.Status
	rollback := func(reason string) spec.RouteStatus {
		st.Phase, st.Reason = "rolledBack", reason
		st.Weight, st.Backends, st.PrimaryBackends, st.Since = 0, "", "", time.Time{}
		return st
	}
	if canary.revision != st.Canary {
		return rollback("canary Service changed or removed")
	}
	if !canary.ready {
		if st.Phase == "waiting" {
			return st
		}
		return rollback("canary Service not ready")
	}
	if st.Backends != "" && st.Backends != canary.backends {
		return rollback("canary backends changed")
	}
	// Don't send a healthy canary's share back to a failed primary. Hold
	// the weight, but don't count the failure toward promotion either.
	st.Reason = ""
	if primary.revision != st.Primary {
		st.Reason = "primary Service changed or removed"
	} else if !primary.ready {
		st.Reason = "primary Service not ready"
	}
	if st.Reason != "" || primary.pending || canary.pending {
		st.Since = time.Time{}
		return st
	}
	if st.Phase == "promoted" {
		return st
	}
	steps := r.Spec.CanarySteps
	next := 0
	if st.Phase == "observing" {
		// Start only after the weight has committed. Never count election
		// grace or time spent waiting for a real heartbeat as observation.
		if st.PrimaryBackends != primary.backends || st.Since.IsZero() || st.Since.Before(v.LeaderSince) || v.Now.Before(st.Since) {
			st.PrimaryBackends = primary.backends
			st.Since = v.Now
			return st
		}
		i := slices.IndexFunc(steps, func(step spec.CanaryStep) bool { return step.Weight == st.Weight })
		if i < 0 || i+1 >= len(steps) {
			return rollback("invalid step")
		}
		if v.Now.Sub(st.Since) < steps[i].Observe.D() {
			return st
		}
		next = i + 1
	}
	st.Weight, st.Since, st.Backends = steps[next].Weight, time.Time{}, canary.backends
	st.Phase = "observing"
	if st.Weight == 100 {
		st.Phase = "promoted"
	}
	return st
}

func (s *Server) canaryBatch(v *ctrl.View, r *spec.Route) *store.Batch {
	_, phase := spec.CanaryTraffic(r)
	if phase != "waiting" && phase != "observing" && phase != "promoted" {
		return nil
	}
	p, c := samplePool(v, r.Spec.Service, r.Spec.Port), samplePool(v, r.Spec.CanaryService, r.Spec.Port)
	updated := *r
	updated.Status = advanceCanary(v, r, p, c)
	if updated.Status == r.Status {
		return nil
	}
	op := store.Status(r.Kind, r.Name, updated.StatusJSON()).IfVersion(r.Version)
	op.UID = r.UID
	return &store.Batch{Ops: []store.Op{op}, BeforeAppend: func() error {
		if cur := s.store.Get(r.Kind, r.Name); cur == nil || cur.Version != r.Version {
			return store.ErrConflict
		}
		if s.raft != nil && s.raft.ReadyTerm() != s.leaderTerm {
			return store.ErrConflict
		}
		// Reuse the rollout read set for both pools, without writing either.
		var reads []store.Op
		for name, sample := range map[string]canarySample{r.Spec.Service: p, r.Spec.CanaryService: c} {
			cur := s.store.Get(spec.KindService, name)
			if cur == nil && sample.version != 0 || cur != nil && cur.Version != sample.version {
				return store.ErrConflict
			}
			if updated.Status.Weight > r.Status.Weight && v.TTL > 0 {
				for node := range sample.read.Nodes {
					if time.Since(v.Seen[node]) > v.TTL {
						return store.ErrConflict
					}
				}
			}
			reads = append(reads, store.Op{Kind: spec.KindService, Name: name, IfRollout: sample.read})
		}
		return s.store.CheckRollouts(reads)
	}}
}

func (s *Server) observeCanaries(ctx context.Context, v *ctrl.View) error {
	for _, r := range v.Routes {
		b := s.canaryBatch(v, r)
		if b == nil {
			continue
		}
		res, err := s.apply(ctx, b)
		if err == nil {
			err = res.Err()
		}
		if errors.Is(err, store.ErrConflict) && !r.Status.Since.IsZero() {
			// A concurrent health report can invalidate a reset too. Never
			// carry this interval forward, or touch a newer Route status.
			reset := *r
			reset.Status.Since = time.Time{}
			op := store.Status(r.Kind, r.Name, reset.StatusJSON()).IfVersion(r.Version)
			op.UID = r.UID
			_, err = s.apply(ctx, &store.Batch{Ops: []store.Op{op}})
		}
		if err != nil && !errors.Is(err, store.ErrConflict) {
			return err
		}
	}
	return nil
}
