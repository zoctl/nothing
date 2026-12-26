package server

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Arm only an explicit apply over an existing spec. Apply sends a fresh
// object; rollback copies the stored object (including its UID). Never infer
// a new watch from the policy alone: the restored spec can have one too,
// and an older leader may have dropped the watch from status.
func (s *Server) armGuards(b *store.Batch) {
	for i, op := range b.Ops {
		o := op.Object
		if op.Type != store.OpPut || o.Kind != spec.KindService || o.UID != 0 || op.If == nil || *op.If == 0 {
			continue
		}
		var sp spec.ServiceSpec
		if json.Unmarshal(o.Spec, &sp) != nil || sp.Rollout == nil || sp.Rollout.Guard == nil {
			continue
		}
		cur := s.store.Get(o.Kind, o.Name)
		if cur == nil || cur.Version != *op.If || cur.UID == 0 {
			continue // the version condition will reject the write
		}
		// A label change doesn't start a generation or extend its deadline.
		if s.sameSpec(cur, o) {
			continue
		}
		svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](cur)
		if err != nil {
			continue
		}
		svc.Status.Guard = spec.GuardStatus{UID: cur.UID, Generation: cur.Generation + 1, Deadline: b.Time.Add(sp.Rollout.Guard.Timeout.D())}
		o = o.Clone()
		o.Status = svc.StatusJSON()
		b.Ops[i].Object = o
	}
}

// Guard observations and controller writes have separate conflict domains.
// A rejected rollback must not block placements or maintenance transactions.
func guardOps(v *ctrl.View, complete bool) []store.Op {
	var ops []store.Op
	for name, svc := range v.Services {
		g := svc.Status.Guard
		if g == (spec.GuardStatus{}) {
			continue
		}
		sample := *svc
		var read *store.RolloutRead
		if complete && g.Result == "" {
			sample.Status, read = v.ObserveRollout(svc)
		}
		// Don't settle on an expired heartbeat before the ordinary node
		// pass commits the loss. Election grace isn't a heartbeat either.
		var target *spec.Object
		if pendingHeartbeat(v, read) {
			sample.Status.Guard.ReadySince = time.Time{}
			sample.Status.Guard.FailingSince = time.Time{}
		} else {
			target = advanceGuard(svc, &sample, v.Now, complete)
		}
		if sample.Status.Guard == g {
			continue
		}
		// Preserve the controller's message and counts. They may already
		// reflect a planned move, unlike the pre-Run readiness sample.
		st := svc.Status
		st.Guard = sample.Status.Guard
		raw, _ := json.Marshal(st)
		op := store.Status(svc.Kind, name, raw)
		if target != nil {
			op = store.Put(target)
		}
		op = op.IfVersion(svc.Version)
		op.UID, op.IfRollout = svc.UID, read
		ops = append(ops, op)
	}
	return ops
}

func pendingHeartbeat(v *ctrl.View, read *store.RolloutRead) bool {
	if read == nil || v.TTL <= 0 {
		return false
	}
	for name := range read.Nodes {
		seen := v.Seen[name]
		if n := v.Nodes[name]; n != nil && n.Status.Ready && (!seen.After(v.LeaderSince) || v.Now.Sub(seen) > v.TTL) {
			return true
		}
	}
	return false
}

// A failed observation write must not let the next tick extend an old
// interval across an observed transition. Clear both clocks even if the
// agent has reported again. Never reset a newer watch or a settled result.
func resetObservation(cur *spec.Object, old *spec.Service) *store.Batch {
	if cur == nil || cur.UID != old.UID || cur.Generation != old.Generation {
		return nil
	}
	svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](cur)
	if err != nil {
		return nil
	}
	g := &svc.Status.Guard
	if *g != old.Status.Guard || g.Result != "" || g.ReadySince.IsZero() && g.FailingSince.IsZero() {
		return nil
	}
	g.ReadySince, g.FailingSince = time.Time{}, time.Time{}
	op := store.Status(cur.Kind, cur.Name, svc.StatusJSON()).IfVersion(cur.Version)
	op.UID = cur.UID
	return &store.Batch{Ops: []store.Op{op}}
}

func (s *Server) observeGuards(ctx context.Context, v *ctrl.View, ops []store.Op) error {
	for _, op := range ops {
		r, err := s.apply(ctx, &store.Batch{Ops: []store.Op{op}})
		if err == nil {
			err = r.Err()
		}
		if errors.Is(err, errQuota) && op.Object != nil {
			// Don't stall unrelated placements or report a rollback that never ran.
			svc := v.Services[op.Object.Name]
			st := svc.Status
			st.Guard.Result = "incomplete"
			raw, _ := json.Marshal(st)
			fallback := store.Status(svc.Kind, svc.Name, raw).IfVersion(svc.Version)
			fallback.UID, fallback.IfRollout = svc.UID, op.IfRollout
			r, err = s.apply(ctx, &store.Batch{Ops: []store.Op{fallback}})
			if err == nil {
				err = r.Err()
			}
		}
		if errors.Is(err, store.ErrConflict) {
			name := op.Name
			if op.Object != nil {
				name = op.Object.Name
			}
			err = s.applyFresh(ctx, func() (*store.Batch, error) {
				return resetObservation(s.store.Get(spec.KindService, name), v.Services[name]), nil
			})
		}
		if err != nil && !errors.Is(err, store.ErrConflict) {
			return err
		}
	}
	return nil
}

func controllerOps(v *ctrl.View) []store.Op {
	ops := ctrl.Run(v)
	for i, op := range ops {
		// A status update must not strip spec fields this leader doesn't know.
		if o := op.Object; o != nil && o.Kind == spec.KindService {
			status := store.Status(o.Kind, o.Name, o.Status)
			status.If, status.UID = op.If, op.UID
			ops[i] = status
		}
	}
	return ops
}

// advanceGuard samples the committed counts. A rollback requires
// both a committed failure and a fresh one for the same UID and generation.
func advanceGuard(old, svc *spec.Service, now time.Time, complete bool) *spec.Object {
	g := &svc.Status.Guard
	if g.Result == "rolledBack" && g.UID == svc.UID && g.Generation+1 == svc.Generation {
		return nil
	}
	r := svc.Spec.Rollout
	if g.UID == 0 || g.UID != svc.UID || g.Generation != svc.Generation || g.Generation < 2 ||
		r == nil || r.Guard == nil || svc.Spec.Every || svc.Spec.ReplicaCount() < 1 {
		*g = spec.GuardStatus{}
		return nil
	}
	if g.Result != "" {
		return nil
	}
	if !complete || g.Deadline.IsZero() || svc.Status.Generation != g.Generation {
		g.Result = "incomplete"
		return nil
	}
	observe := r.Guard.Observe.D()
	// A late tick can confirm an observation but can't extend its window.
	if spec.RolloutReady(svc) {
		g.FailingSince = time.Time{}
		if g.ReadySince.IsZero() && !now.After(g.Deadline) {
			g.ReadySince = now
		}
		end := g.ReadySince.Add(observe)
		if !g.ReadySince.IsZero() && !now.Before(end) && !g.Deadline.Before(end) {
			g.Result = "ready"
		} else if !now.Before(g.Deadline) {
			g.Result = "incomplete"
		}
		return nil
	}
	g.ReadySince = time.Time{}
	// A move can temporarily add a replica to an otherwise healthy set.
	// It isn't settled, but the extra copy isn't evidence of failure either.
	st, want := svc.Status, svc.Spec.ReplicaCount()
	if st.Replicas > want && st.Updated == st.Replicas && st.Ready >= want {
		g.FailingSince = time.Time{}
		if !now.Before(g.Deadline) {
			g.Result = "incomplete"
		}
		return nil
	}
	if now.Before(g.Deadline) {
		if g.FailingSince.IsZero() {
			g.FailingSince = now
		}
		return nil
	}
	g.Result = "incomplete"
	if old.Status.Generation != g.Generation || spec.RolloutReady(old) || g.FailingSince.IsZero() || g.Deadline.Sub(g.FailingSince) < observe {
		return nil
	}
	if len(old.History) == 0 || old.History[0].Generation != g.Generation-1 {
		return nil
	}
	// Check that this server understands the target but restore the exact
	// stored JSON, not a re-encoding with today's defaults.
	prev := old.History[0].Spec
	o := &spec.Object{Meta: old.Meta, Spec: prev}
	if spec.Check(o) != nil {
		return nil
	}
	g.Result = "rolledBack"
	o.Spec, o.Status = prev, svc.StatusJSON()
	holdGit(o)
	return o
}
