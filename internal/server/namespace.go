package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Namespaces partition existing Service names, not mutable labels. Servers
// must use the same policy. Unlisted names keep their existing semantics.
type Namespaces map[string]ServiceNamespace

type ServiceNamespace struct {
	Isolation   *Tenant  `json:"isolation,omitempty"`
	Services    []string `json:"services"`
	MaxReplicas int32    `json:"maxReplicas"`
	MaxCPU      int64    `json:"maxCPU,omitempty"`
	MaxMemory   int64    `json:"maxMemory,omitempty"`
	MaxDisk     int64    `json:"maxDisk,omitempty"`
	MaxIOPS     int64    `json:"maxIOPS,omitempty"`
	Scalers     []string `json:"scalers,omitempty"`
	Deployers   []string `json:"deployers,omitempty"`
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
		if min(q.MaxCPU, q.MaxMemory, q.MaxDisk, q.MaxIOPS) < 0 {
			return errors.New("namespace reservation limits cannot be negative")
		}
		for _, svc := range q.Services {
			if spec.ValidName(svc, 50) != nil || seen[svc] {
				return errors.New("namespaces require valid, disjoint Service names")
			}
			seen[svc] = true
		}
		for _, actors := range [][]string{q.Scalers, q.Deployers} {
			for _, actor := range actors {
				if spec.ValidName(actor, 63) != nil {
					return errors.New("invalid namespace scaler or deployer")
				}
			}
		}
	}
	return nil
}

// Require explicit membership even on reads, including cluster-token reads.
func (s *Server) inNamespace(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ns, ok := s.cfg.Namespaces[r.PathValue("namespace")]
		admin, named := r.Context().Value(namespaceAdminKey{}).(namespaceAdmin)
		allowed := s.adminBearer(r) || named && admin.namespace == r.PathValue("namespace")
		if !ok || r.TLS == nil || !s.delegationTLS() || !allowed {
			writeErr(w, 403, errors.New("namespace not available"))
			return
		}
		name := r.PathValue("name")
		members := ns.members(r.PathValue("kind"))
		if r.Method != http.MethodPost && (len(members) == 0 || name != "" && !slices.Contains(members, name)) {
			writeErr(w, 404, errors.New("not a member of this namespace"))
			return
		}
		next(w, r)
	}
}

var errQuota = errors.New("namespace quota")

// Each dimension is checked independently so an over-budget namespace
// can shrink one reservation without having to fix every other one first.
var quotaFields = [...]string{"replicas", "cpu", "memory", "disk", "iops"}

type budget [len(quotaFields)]int64

func (q ServiceNamespace) limits() budget {
	return budget{int64(q.MaxReplicas), q.MaxCPU, q.MaxMemory, q.MaxDisk, q.MaxIOPS}
}

func (limits budget) desired(o *spec.Object, changed bool) (budget, error) {
	var use budget
	if o == nil {
		return use, nil
	}
	var sp struct {
		Resources *spec.Resources `json:"resources"`
		Replicas  *int            `json:"replicas"`
		Every     bool            `json:"every"`
	}
	if json.Unmarshal(o.Spec, &sp) != nil || sp.Every || sp.Replicas != nil && *sp.Replicas < 0 {
		return use, fmt.Errorf("%w: %s requires fixed replicas", errQuota, o.Ref())
	}
	// A Job reserves one slot through completion, until deleted.
	n := int64(1)
	if o.Kind != spec.KindJob && sp.Replicas != nil {
		n = int64(*sp.Replicas)
	}
	if n == 0 {
		return use, nil
	}
	r := sp.Resources
	if r == nil {
		r = &spec.Resources{}
	}
	per := budget{1, int64(r.CPU), int64(r.Memory), int64(r.Disk), int64(r.IOPS)}
	for i, limit := range limits {
		if limit == 0 {
			continue
		}
		if per[i] == 0 && changed {
			return use, fmt.Errorf("%w: %s needs a %s reservation", errQuota, o.Ref(), quotaFields[i])
		}
		if per[i] < 0 || per[i] > math.MaxInt64/n {
			return use, fmt.Errorf("%w: invalid %s total for %s", errQuota, quotaFields[i], o.Ref())
		}
		use[i] = n * per[i]
	}
	return use, nil
}

// Plan outside the Raft lock. At append, compare the workload index after
// earlier entries have applied, so two requests can't spend the same spare.
func (s *Server) quotaCheck(b *store.Batch, prior func() error) (func() error, error) {
	if len(s.cfg.Namespaces) == 0 {
		return prior, nil
	}
	if err := s.tenants.check(b); err != nil {
		return nil, err
	}
	var puts map[string]*spec.Object
	for _, op := range b.Ops {
		if o := op.Object; op.Type == store.OpPut && (o.Kind == spec.KindService || o.Kind == spec.KindJob && s.tenants.owners[o.Ref()] != "") {
			if puts == nil {
				puts = make(map[string]*spec.Object)
			}
			if puts[o.Ref()] != nil {
				return nil, fmt.Errorf("%w: duplicate workload write", errQuota)
			}
			puts[o.Ref()] = o
		}
	}
	if len(puts) == 0 {
		return prior, nil
	}
	kinds := []string{spec.KindService}
	if len(s.tenants.owners) > 0 {
		kinds = append(kinds, spec.KindJob)
	}
	index := s.store.KindIndex(kinds...)
	affected := false
	for name, q := range s.cfg.Namespaces {
		refs := q.refs()
		if !slices.ContainsFunc(refs, func(ref string) bool { return puts[ref] != nil }) {
			continue
		}
		affected = true
		limits := q.limits()
		left := limits
		var growing [len(quotaFields)]bool
		for _, ref := range refs {
			kind, id, _ := strings.Cut(ref, "/")
			cur := s.store.Get(kind, id)
			before, err := limits.desired(cur, false)
			count := before
			if next := puts[ref]; next != nil {
				var e error
				count, e = limits.desired(next, true)
				if e != nil {
					return nil, e
				}
			} else if err != nil {
				return nil, err
			}
			for i, n := range count {
				if err != nil || n > before[i] {
					growing[i] = true
				}
				// A partial batch cannot count on another conditional write succeeding.
				if !b.Atomic && len(b.Ops) > 1 {
					if err != nil {
						return nil, err
					}
					n = max(n, before[i])
				}
				if left[i] >= 0 {
					left[i] -= n
				}
			}
		}
		for i, n := range left {
			if n < 0 && growing[i] {
				return nil, fmt.Errorf("%w: %s allows %d %s", errQuota, name, limits[i], quotaFields[i])
			}
		}
	}
	if !affected {
		return prior, nil
	}
	return func() error {
		if s.store.KindIndex(kinds...) != index {
			return store.ErrConflict
		}
		if prior != nil {
			return prior()
		}
		return nil
	}, nil
}
