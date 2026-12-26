package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Namespaces partition existing Service names, not mutable labels. Servers
// must use the same policy. Unlisted names keep their existing semantics.
type Namespaces map[string]struct {
	Services    []string `json:"services"`
	MaxReplicas int32    `json:"maxReplicas"`
	Scalers     []string `json:"scalers,omitempty"`
}

func (ns Namespaces) Validate(token string, secureServer bool) error {
	if len(ns) == 0 {
		return nil
	}
	if !secureServer || !clusterKey(token) {
		return errors.New("namespaces require a TLS server without plain fallback and a cluster token")
	}
	seen := map[string]bool{}
	for name, q := range ns {
		if spec.ValidName(name, 63) != nil || len(q.Services) == 0 || q.MaxReplicas <= 0 {
			return errors.New("namespaces require a name, services and positive maxReplicas")
		}
		for _, svc := range q.Services {
			if spec.ValidName(svc, 50) != nil || seen[svc] {
				return errors.New("namespaces require valid, disjoint Service names")
			}
			seen[svc] = true
		}
		for _, actor := range q.Scalers {
			if spec.ValidName(actor, 63) != nil {
				return errors.New("invalid namespace scaler")
			}
		}
	}
	return nil
}

var errQuota = errors.New("namespace replica quota")

func desired(o *spec.Object) (int64, error) {
	if o == nil {
		return 0, nil
	}
	var sp spec.ServiceSpec
	if json.Unmarshal(o.Spec, &sp) != nil || sp.Every || sp.ReplicaCount() < 0 {
		return 0, fmt.Errorf("%w: %s requires fixed replicas", errQuota, o.Ref())
	}
	return int64(sp.ReplicaCount()), nil
}

// Plan outside the Raft lock. At append, compare the Service index after
// earlier entries have applied, so two requests can't spend the same spare.
func (s *Server) quotaCheck(b *store.Batch, prior func() error) (func() error, error) {
	if len(s.cfg.Namespaces) == 0 {
		return prior, nil
	}
	var puts map[string]*spec.Object
	for _, op := range b.Ops {
		if o := op.Object; op.Type == store.OpPut && o.Kind == spec.KindService {
			if puts == nil {
				puts = make(map[string]*spec.Object)
			}
			if puts[o.Name] != nil {
				return nil, fmt.Errorf("%w: duplicate Service write", errQuota)
			}
			puts[o.Name] = o
		}
	}
	if len(puts) == 0 {
		return prior, nil
	}
	index := s.store.KindIndex(spec.KindService)
	affected := false
	for name, q := range s.cfg.Namespaces {
		if !slices.ContainsFunc(q.Services, func(svc string) bool { return puts[svc] != nil }) {
			continue
		}
		affected = true
		left := int64(q.MaxReplicas)
		growing := false
		for _, svc := range q.Services {
			cur := s.store.Get(spec.KindService, svc)
			before, err := desired(cur)
			next := puts[svc]
			if next == nil {
				next = cur
			}
			count, e := desired(next)
			if e != nil {
				return nil, e
			}
			if err != nil || count > before {
				growing = true
			}
			// A partial batch cannot count on another conditional write succeeding.
			if !b.Atomic && len(b.Ops) > 1 {
				count = max(count, before)
			}
			if left >= 0 {
				left -= count
			}
		}
		if left < 0 && growing {
			return nil, fmt.Errorf("%w: %s allows %d desired replicas", errQuota, name, q.MaxReplicas)
		}
	}
	if !affected {
		return prior, nil
	}
	return func() error {
		if s.store.KindIndex(spec.KindService) != index {
			return store.ErrConflict
		}
		if prior != nil {
			return prior()
		}
		return nil
	}, nil
}
