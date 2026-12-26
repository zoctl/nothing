package ctrl

import (
	"errors"
	"maps"

	"github.com/zoctl/nothing/internal/spec"
)

// GrowthPreview compares one Pool pass with and without the new replicas.
// Both include the same outstanding demand and machines already on the way.
type GrowthPreview struct {
	Placed, Covered, Waiting int
	Baseline, Projected      map[string]int
}

// PreviewGrowth adds ordinary replicas to a settled Service. It doesn't
// replay heartbeats or evictions, or advance any other workload.
func (base *View) PreviewGrowth(name string, next int) (GrowthPreview, error) {
	var result GrowthPreview
	svc := base.Services[name]
	if svc == nil || svc.Spec.Every || svc.Spec.Stable || base.incomplete {
		return result, errors.New("growth preview needs a complete inventory and a fixed, non-stable Service")
	}
	current := svc.Spec.ReplicaCount()
	if current < 0 || next <= current || next-current > 256 {
		return result, errors.New("growth preview needs 1 to 256 additional replicas")
	}
	// Bound packing work even for a small change with a large existing queue.
	room := 4096 - (next - current)
	for _, s := range base.Services {
		if !s.Spec.Every && unplaced(s.Status.Message) {
			n := s.Spec.ReplicaCount()
			if n < 0 || n > room {
				return result, errors.New("too many pending Service replicas for growth preview")
			}
			room -= n
		}
	}
	for _, j := range base.Jobs {
		if !j.Spec.Every && !j.Status.Done() && unplaced(j.Status.Message) {
			room--
			if room < 0 {
				return result, errors.New("too much pending work for growth preview")
			}
		}
	}
	v := View{
		Now: base.Now, Leader: base.Leader, Nodes: base.Nodes, Jobs: base.Jobs, Pools: base.Pools,
		Services: maps.Clone(base.Services), Instances: maps.Clone(base.Instances),
	}
	v.defaults()
	s := *svc
	v.Services[name] = &s
	liveCount := 0
	for _, in := range v.owned(s.Ref()) {
		if !live(in) {
			continue
		}
		n := v.Nodes[in.Spec.Node]
		if n == nil || !n.Status.Ready || n.Spec.Drain {
			return result, errors.New("growth preview needs ready, non-draining replica nodes")
		}
		liveCount++
	}
	if liveCount != current {
		return result, errors.New("replica count changed before growth preview")
	}
	result.Baseline, _ = v.previewPools(s.Ref())
	s.Spec.Replicas = &next
	s.Status.Message = ""
	for range next - current {
		node, ports, why := v.place(s.Ref(), &s.Spec.Template)
		if node == "" {
			s.Status.Message = why
			break
		}
		v.newInstance(spec.KindService, name, s.Generation, s.Labels, &s.Spec.Template, node, ports, "")
		result.Placed++
	}
	result.Projected, result.Covered = v.previewPools(s.Ref())
	result.Waiting = next - current - result.Placed - result.Covered
	return result, nil
}

func (v View) previewPools(owner string) (map[string]int, int) {
	// The controller replaces Pool status and can mark idle nodes for drain.
	v.w = writer{at: map[string]int{}}
	v.Nodes = maps.Clone(v.Nodes)
	for name, n := range v.Nodes {
		node := *n
		v.Nodes[name] = &node
	}
	v.Pools = maps.Clone(v.Pools)
	for name, p := range v.Pools {
		pool := *p
		v.Pools[name] = &pool
	}
	claims := pools(&v)
	desired := make(map[string]int, len(v.Pools))
	for name, p := range v.Pools {
		desired[name] = p.Status.Desired
	}
	return desired, claims[owner].replicas
}
