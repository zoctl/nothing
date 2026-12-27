package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/cloud"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// The pool actuator: ctrl decides each pool's size and which node goes;
// this makes the cloud match, on the leader. It takes a draining node's
// machine away once its instances stopped (or Drain ran out), taking a
// server out of Raft first, and deletes the node; ctrl then lowers the
// pool's Desired.

// goneFor is how long a removed node's heartbeats are refused.
const goneFor = 10 * time.Minute

type poolGroup struct {
	key   string // what the group was made from: a changed pool or secret makes another
	group cloud.Group
}

func (s *Server) poolLoop() {
	defer s.wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { <-s.stop; cancel() }()
	groups := map[string]*poolGroup{}
	t := time.NewTicker(s.cfg.PoolEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if !s.raft.IsLeader() {
			clear(groups)
			continue
		}
		objs, _ := s.store.List(spec.KindPool, nil)
		for _, o := range objs {
			p, err := spec.Decode[spec.PoolSpec, spec.PoolStatus](o)
			if err != nil {
				continue
			}
			cctx, ccancel := context.WithTimeout(ctx, 30*time.Second)
			if err := s.syncPool(cctx, p, groups); err != nil && ctx.Err() == nil {
				s.cfg.Logf("pool %s: %v", p.Name, err)
			}
			ccancel()
		}
	}
}

func (s *Server) poolGroup(p *spec.Pool, groups map[string]*poolGroup) (cloud.Group, error) {
	name := cmpOr(p.Spec.AWS != nil, func() string { return p.Spec.AWS.Secret }, func() string { return p.Spec.GCP.Secret })
	if s.tenants.reservedSecret(name) {
		return nil, fmt.Errorf("isolated Secret cannot authenticate a Pool")
	}
	o := s.store.Get(spec.KindSecret, name)
	if o == nil {
		return nil, fmt.Errorf("no secret %s", name)
	}
	// By the pool's spec, not its version: its status changes all the
	// time while it grows or shrinks, and a new client would ask the
	// cloud for a new token on every pass just then. The UIDs tell a
	// pool or a secret made again from the one before.
	key := fmt.Sprintf("%d/%d/%d/%d", p.UID, p.Generation, o.UID, o.Version)
	if g := groups[p.Name]; g != nil && g.key == key {
		return g.group, nil
	}
	sec, err := s.openSecret(o, true)
	if err != nil {
		return nil, err
	}
	var sp spec.SecretSpec
	if err := json.Unmarshal(sec.Spec, &sp); err != nil {
		return nil, err
	}
	g, err := s.cfg.Groups(&p.Spec, sp.Data)
	if err != nil {
		return nil, err
	}
	groups[p.Name] = &poolGroup{key: key, group: g}
	return g, nil
}

func cmpOr(c bool, a, b func() string) string {
	if c {
		return a()
	}
	return b()
}

func (s *Server) syncPool(ctx context.Context, p *spec.Pool, groups map[string]*poolGroup) error {
	g, err := s.poolGroup(p, groups)
	if err != nil {
		return err
	}
	// A previously committed removal may predate the reservation.
	held := func(node string) bool {
		v, errs := ctrl.Load(s.store)
		v.Now = time.Now().UTC()
		return len(errs) != 0 || v.PoolHeld(p, node)
	}
	// First a node on its way out, one at a time.
	for name, since := range p.Status.Removing {
		o := s.store.Get(spec.KindNode, name)
		if o == nil {
			continue
		}
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if err != nil {
			return err
		}
		if held(name) || s.holds(name) && time.Since(since) < p.Spec.Drain.D() {
			return nil // still draining
		}
		if p.Spec.Servers && n.Status.Address != "" && contains(s.raft.Peers(), n.Status.Address) {
			if err := s.RemoveServer(ctx, n.Status.Address); err != nil {
				return fmt.Errorf("taking %s out of raft: %w", name, err)
			}
		}
		id := cmpOr(n.Labels[p.Spec.InstanceLabel] != "", func() string { return n.Labels[p.Spec.InstanceLabel] }, func() string { return name })
		if err := g.Remove(ctx, id); err != nil && !notFound(err) {
			return fmt.Errorf("removing %s (%s): %w", name, id, err)
		}
		s.cfg.Logf("pool %s: removed %s (%s)", p.Name, name, id)
		// Its agent may heartbeat a little longer while the machine shuts
		// down: that mustn't bring the node back.
		s.mu.Lock()
		for n, t := range s.gone {
			if time.Since(t) > goneFor {
				delete(s.gone, n)
			}
		}
		s.gone[name] = time.Now()
		s.mu.Unlock()
		// This node whatever its version: a heartbeat that landed while
		// the cloud was asked mustn't keep it, and asking the cloud again
		// for a machine on its way out is an error with most of them.
		del := store.Delete(spec.KindNode, name)
		del.UID = n.UID
		res, err := s.apply(ctx, &store.Batch{Ops: []store.Op{del}})
		if err == nil {
			err = res.Err()
		}
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("deleting node %s: %w", name, err)
		}
		return nil // the controllers lower Desired; the next pass compares
	}
	if len(p.Status.Removing) > 0 {
		// A node just removed: wait for the controllers to lower Desired
		// before comparing, or the machine comes straight back.
		return nil
	}
	term := s.raft.ReadyTerm()
	if term == 0 {
		return nil
	}
	size, err := g.Size(ctx)
	if err != nil {
		return err
	}
	if size < 0 {
		return errors.New("negative cloud group size")
	}
	target := p.Status.Desired
	if target < p.Spec.Min {
		return nil // wait for the controller to set the new floor
	}
	if size > target && held("") {
		return nil
	}
	if size < target {
		// Desired can predate a tighter budget. Limit new requests without
		// terminating machines already above it. Restore min immediately.
		target = min(target, max(size, p.Spec.GrowthLimit()))
		if step := p.Spec.MaxGrowth; step > 0 && target-size > step {
			target = min(target, max(p.Spec.Min, size+step))
		}
		if target == size {
			return nil
		}
		// Size is a cloud RPC. Confirm leadership and recheck the plan
		// after it returns, even if the old spec had no budget.
		if _, err := s.raft.Apply(ctx, nil); err != nil {
			return err
		}
	}
	if size != target {
		cur := s.store.Get(spec.KindPool, p.Name)
		if cur == nil || cur.UID != p.UID || cur.Version != p.Version || s.raft.ReadyTerm() != term {
			return nil
		}
		if err := g.Resize(ctx, target); err != nil {
			return err
		}
		s.cfg.Logf("pool %s: %d machines, was %d", p.Name, target, size)
	}
	return nil
}

// holds says whether node still runs instances other than every-node
// work, which stops with the node anyway.
func (s *Server) holds(node string) bool {
	objs, _ := s.store.List(spec.KindInstance, nil)
	for _, o := range objs {
		in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if err != nil || in.Spec.Node != node || in.Status.Terminal() {
			continue
		}
		kind, name, _ := strings.Cut(in.Owner, "/")
		if kind == spec.KindService {
			if so := s.store.Get(spec.KindService, name); so != nil {
				if sv, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](so); err == nil && sv.Spec.Every {
					continue
				}
			}
		}
		return true
	}
	return false
}

func contains(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}

// notFound is a cloud saying the machine is already gone.
func notFound(err error) bool {
	m := strings.ToLower(err.Error())
	return strings.Contains(m, "not found") || strings.Contains(m, "notfound") || strings.Contains(m, "was not found")
}

// defaultGroups talks to the clouds over the public internet, with the
// system's roots rather than the cluster's.
func defaultGroups(p *spec.PoolSpec, secret map[string]string) (cloud.Group, error) {
	return cloud.New(&http.Client{Timeout: 30 * time.Second}, p, secret)
}
