package ctrl

import (
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// ClosePreview plans an early expiry without running other controllers.
// Unlike a timer, an operator's request must match both halves of one creation.
func (v *View) ClosePreview(name string, uid uint64, until time.Time) *store.Batch {
	svc, route := v.Services[name], v.Routes[name]
	if v.incomplete || uid == 0 || until.IsZero() || svc == nil || route == nil ||
		svc.UID != uid || route.UID != uid || !svc.PreviewUntil.Equal(until) || !route.PreviewUntil.Equal(until) || route.Spec.Service != name {
		return nil
	}
	read := &store.RolloutRead{Instances: make(map[string]uint64)}
	del := store.Delete(spec.KindService, name).IfVersion(svc.Version)
	del.UID, del.IfRollout = uid, read
	unroute := store.Delete(spec.KindRoute, name).IfVersion(route.Version)
	unroute.UID = uid
	b := &store.Batch{Atomic: true, Ops: []store.Op{unroute, del}}
	// Also guard against a placement committed while this batch waits to append.
	for _, in := range v.owned(svc.Ref()) {
		if in.Spec.PreviewUID != uid {
			return nil
		}
		read.Instances[in.Name] = in.Version
		if !running(in) || in.Spec.Desired == spec.DesiredStop {
			continue
		}
		stop := *in
		stop.Spec.Desired, stop.Spec.Reason = spec.DesiredStop, "owner deleted"
		op := store.Put(&spec.Object{Meta: stop.Meta, Spec: stop.SpecJSON()}).IfVersion(in.Version)
		op.UID = in.UID
		b.Ops = append(b.Ops, op)
	}
	return b
}

// Remove both objects before placement so gc stops the instances in the
// same conditional batch. A stale view must not retire a replacement.
func expirePreviews(v *View) {
	expire(v, v.Routes)
	expire(v, v.Services)
}

func expire[S, T any](v *View, objects map[string]*spec.Typed[S, T]) {
	var due []string
	for name, o := range objects {
		if !o.PreviewUntil.IsZero() && !v.Now.Before(o.PreviewUntil) {
			due = append(due, name)
		}
	}
	slices.Sort(due)
	for _, name := range due {
		remove(v, objects[name], objects)
		v.Atomic = true
	}
}
