package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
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
		// Earlier leaders must see an unknown phase rather than discard a gate.
		if route.CanaryMetrics != nil {
			for _, name := range route.CanaryMetrics.Ingress {
				if _, worker := s.placement(name); worker {
					return fmt.Errorf("%s: scoped workers cannot report canary metrics", o.Ref())
				}
			}
			st.Phase = route.CanaryMetricPhase()
			if d := route.CanaryMetrics.ProgressDeadline.D(); d > 0 {
				st.Deadline = time.Now().UTC().Add(d)
			}
		} else if slices.ContainsFunc(route.CanarySteps, func(step spec.CanaryStep) bool { return step.Manual }) {
			st.Phase = "gated"
		}
		for name, pin := range map[string]*spec.ServiceRevision{route.Service: &st.Primary, route.CanaryService: &st.Canary} {
			cur := s.store.Get(spec.KindService, name)
			if cur == nil {
				return fmt.Errorf("%s: deploy Service/%s before canarySteps", o.Ref(), name)
			}
			svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](cur)
			if err == nil && svc.Spec.Autoscale != nil {
				return fmt.Errorf("%s: remove autoscale from Service/%s before canarySteps", o.Ref(), name)
			}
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

const deadlineExceeded = "canary progress deadline exceeded"

func (s *Server) advanceCanary(v *ctrl.View, r *spec.Route, primary, canary canarySample, tick bool) spec.RouteStatus {
	st := r.Status
	// Rebuild the gate from current observations, never from an approval
	// left by a client or a previous term.
	st.Awaiting, st.GateTerm = 0, 0
	rollback := func(reason string) spec.RouteStatus {
		st.Phase, st.Reason, st.MetricTerm = "rolledBack", reason, 0
		st.Weight, st.Backends, st.PrimaryBackends, st.Since = 0, "", "", time.Time{}
		return st
	}
	// Only the observation window restarts after an election. A missing
	// deadline on a timed plan must not grant an unlimited window.
	expired := st.Phase == "timed" && !v.Now.Before(st.Deadline)
	if expired && st.Weight == 0 {
		return rollback(deadlineExceeded)
	}
	if canary.revision != st.Canary {
		return rollback("canary Service changed or removed")
	}
	if !canary.ready {
		if st.Weight == 0 {
			st.Since, st.MetricTerm, st.Reason = time.Time{}, 0, ""
			return st
		}
		return rollback("canary Service not ready")
	}
	if st.Weight > 0 && st.Backends != canary.backends {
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
	if expired && st.Reason == "" && !primary.pending {
		return rollback(deadlineExceeded)
	}
	if st.Reason != "" || primary.pending || canary.pending {
		st.Since, st.MetricTerm = time.Time{}, 0
		return st
	}
	if st.Phase == "promoted" {
		return st
	}
	steps := r.Spec.CanarySteps
	next := 0
	measured := r.Spec.CanaryMetrics != nil
	if st.Weight > 0 || measured {
		// Start only after the weight has committed. Never count election
		// grace or time spent waiting for a real heartbeat as observation.
		newWindow := st.Since.IsZero() || st.Since.Before(v.LeaderSince) || v.Now.Before(st.Since) || st.PrimaryBackends != primary.backends
		if newWindow || measured && (st.MetricTerm != v.LeaderTerm || st.Backends != canary.backends) {
			st.PrimaryBackends, st.Backends = primary.backends, canary.backends
			if measured {
				st.MetricTerm = v.LeaderTerm
				st.Reason = waitingReports
			}
			st.Since = v.Now
			return st
		}
	}
	var observe time.Duration
	if st.Weight > 0 {
		i := slices.IndexFunc(steps, func(step spec.CanaryStep) bool { return step.Weight == st.Weight })
		if i < 0 || i+1 == len(steps) && !st.ChecksCutover() {
			return rollback("invalid step")
		}
		observe = steps[i].Observe.D()
		if !measured && v.Now.Sub(st.Since) < observe {
			return st
		}
		next = i + 1
	}
	if measured {
		reason, failed := s.checkTraffic(v, r, observe, tick)
		if failed {
			return rollback(reason)
		}
		if reason != "" {
			st.Reason = reason
			return st
		}
	}
	if next == len(steps) {
		// Full traffic is already committed. Only now stop HTTP checks.
		st.Phase, st.Since, st.MetricTerm = "promoted", time.Time{}, 0
		return st
	}
	st.Backends = canary.backends
	if steps[next].Manual {
		st.Awaiting, st.GateTerm, st.PrimaryBackends = steps[next].Weight, v.LeaderTerm, primary.backends
		return st
	}
	return startStep(st, steps[next].Weight)
}

func startStep(st spec.RouteStatus, weight int) spec.RouteStatus {
	st.Weight, st.Since, st.Awaiting, st.GateTerm = weight, time.Time{}, 0, 0
	st.MetricTerm = 0
	if st.Phase == "waiting" {
		st.Phase = "observing"
	}
	if weight == 100 && !st.ChecksCutover() {
		st.Phase = "promoted"
	}
	return st
}

// Recheck only this plan and its two pools. Unrelated agent reports
// must not keep a promotion or its read-only confirmation from succeeding.
func (s *Server) checkCanaryInputs(v *ctrl.View, r *spec.Route, p, c canarySample, advancing bool) error {
	if cur := s.store.Get(r.Kind, r.Name); cur == nil || cur.Version != r.Version {
		return store.ErrConflict
	}
	if s.raft != nil && (v.LeaderTerm == 0 || s.raft.ReadyTerm() != v.LeaderTerm) {
		return store.ErrConflict
	}
	var reads []store.Op
	for name, sample := range map[string]canarySample{r.Spec.Service: p, r.Spec.CanaryService: c} {
		cur := s.store.Get(spec.KindService, name)
		if cur == nil && sample.version != 0 || cur != nil && cur.Version != sample.version {
			return store.ErrConflict
		}
		if advancing && v.TTL > 0 {
			for node := range sample.read.Nodes {
				if time.Since(v.Seen[node]) > v.TTL {
					return store.ErrConflict
				}
			}
		}
		reads = append(reads, store.Op{Kind: spec.KindService, Name: name, IfRollout: sample.read})
	}
	return s.store.CheckRollouts(reads)
}
func (s *Server) canaryBatch(v *ctrl.View, r *spec.Route, approve int) *store.Batch {
	_, phase := spec.CanaryTraffic(r)
	measured := phase != "" && phase == r.Spec.CanaryMetricPhase()
	if phase != "waiting" && phase != "observing" && phase != "promoted" && phase != "gated" && !measured {
		return nil
	}
	p, c := samplePool(v, r.Spec.Service, r.Spec.Port), samplePool(v, r.Spec.CanaryService, r.Spec.Port)
	updated := *r
	updated.Status = s.advanceCanary(v, r, p, c, approve == 0)
	decision := updated.Status
	if approve != 0 {
		// Re-sampling must produce exactly the gate the operator reviewed,
		// including both backend sets, the target weight and leader term.
		if (phase != "gated" && !measured) || updated.Status != r.Status || r.Status.Awaiting != approve {
			return nil
		}
		updated.Status = startStep(updated.Status, approve)
	} else if updated.Status == r.Status {
		return nil
	}
	// Finishing the 100% window is a promotion even without a weight change.
	advancing := updated.Status.Weight > r.Status.Weight || phase != "promoted" && updated.Status.Phase == "promoted"
	op := store.Status(r.Kind, r.Name, updated.StatusJSON()).IfVersion(r.Version)
	op.UID = r.UID
	return &store.Batch{Ops: []store.Op{op}, BeforeAppend: func() error {
		if err := s.checkCanaryInputs(v, r, p, c, advancing); err != nil {
			return err
		}
		if r.Status.Weight > 0 && updated.Status.Reason == deadlineExceeded {
			// Only the primary needs a fresh heartbeat to take traffic back.
			fresh := *v
			fresh.Now = time.Now().UTC()
			if pendingHeartbeat(&fresh, p.read) {
				return store.ErrConflict
			}
		}
		if measured && (advancing || updated.Status.Awaiting != 0) {
			for _, name := range r.Spec.CanaryMetrics.Ingress {
				n := s.store.Get(spec.KindNode, name)
				if n == nil || v.Nodes[name] == nil || n.Version != v.Nodes[name].Version {
					return store.ErrConflict
				}
			}
			fresh := *v
			fresh.Now = time.Now().UTC()
			if s.advanceCanary(&fresh, r, p, c, false) != decision {
				return errTrafficChanged
			}
		}
		return nil
	}}
}

func (s *Server) observeCanaries(ctx context.Context, v *ctrl.View) error {
	s.mu.Lock()
	s.traffic.expire(v)
	s.mu.Unlock()
	for _, r := range v.Routes {
		b := s.canaryBatch(v, r, 0)
		if b == nil {
			continue
		}
		res, err := s.apply(ctx, b)
		if err == nil {
			err = res.Err()
		}
		if errors.Is(err, errTrafficChanged) {
			continue
		}
		if errors.Is(err, store.ErrConflict) && !r.Status.Since.IsZero() {
			// A concurrent health report can invalidate a reset too. Never
			// carry this interval forward, or touch a newer Route status.
			reset := *r
			reset.Status.Since, reset.Status.Awaiting, reset.Status.GateTerm, reset.Status.MetricTerm = time.Time{}, 0, 0, 0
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

// Promotion is a conditional transition, not a persistent permission to
// advance later. Do not retry against a fresher version on a conflict.
func (s *Server) handlePromote(w http.ResponseWriter, req *http.Request) {
	name := req.PathValue("name")
	version, err := strconv.ParseUint(req.PathValue("version"), 10, 64)
	weight, weightErr := strconv.Atoi(req.PathValue("weight"))
	if err != nil || version == 0 || weightErr != nil || weight < 1 || weight > 100 || spec.ValidName(name, 253) != nil {
		writeErr(w, http.StatusBadRequest, errors.New("want Route name, version and target weight from 1 to 100"))
		return
	}
	v, errs := ctrl.Load(s.store)
	s.controllerClock(v)
	r := v.Routes[name]
	var b *store.Batch
	if len(errs) == 0 && r != nil && r.Version == version && v.LeaderTerm != 0 && s.raft.ReadyTerm() == v.LeaderTerm {
		b = s.canaryBatch(v, r, weight)
	}
	if b == nil {
		writeErr(w, http.StatusConflict, errors.New("no matching ready promotion; check the Route again"))
		return
	}
	if g, ok := req.Context().Value(promotionKey{}).(promotionGrant); ok {
		g.bind(b)
	}
	res, err := s.apply(req.Context(), b)
	if err == nil {
		err = res.Err()
	}
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	writeJSON(w, s.store.Index(), map[string]int{"weight": weight})
}
