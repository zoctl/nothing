package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const scalePrefix = "/v1/scale/"

// ScalePath is also the exact scope of a delegated scale. There is no body
// in which a caller could substitute a different workload or placement.
func ScalePath(resource string) string {
	count := serviceAction(resource)
	n, err := strconv.ParseUint(count, 10, 31)
	if err != nil || strconv.FormatUint(n, 10) != count {
		return ""
	}
	return scalePrefix + resource
}

// Both actions pin an existing namespaced Service. The caller validates
// the last field as a replica count or manifest digest.
func serviceAction(resource string) string {
	f := strings.SplitN(resource, "/", 6)
	if len(f) != 5 || spec.ValidName(f[0], 63) != nil || spec.ValidName(f[1], 50) != nil {
		return ""
	}
	for _, field := range f[2:4] {
		n, err := strconv.ParseUint(field, 10, 64)
		if err != nil || n == 0 || strconv.FormatUint(n, 10) != field {
			return ""
		}
	}
	return f[4]
}

func ScaleToken(token, name, resource string, ttl time.Duration) (string, error) {
	path := ScalePath(resource)
	if path == "" {
		return "", errors.New("expected NAMESPACE/SERVICE/UID/VERSION/REPLICAS")
	}
	return mintPromoter(token, name, path, ttl)
}

func (s *Server) allowsScale(path string, grant promotionGrant) bool {
	scope, ok := strings.CutPrefix(path, scalePrefix)
	if !ok || ScalePath(scope) != path || !s.delegationTLS() {
		return false
	}
	fields := strings.Split(scope, "/")
	ns := s.cfg.Namespaces[fields[0]]
	return slices.Contains(ns.Services, fields[1]) && (grant.name == "" || slices.Contains(ns.Scalers, grant.name))
}

// A traffic split pins both Service generations. Recheck under the append
// lock since a split can appear after a sample or a delegated approval.
func (s *Server) checkScaleRoutes(name string) error {
	routes, _ := s.store.List(spec.KindRoute, nil)
	for _, route := range routes {
		var rt spec.RouteSpec
		if json.Unmarshal(route.Spec, &rt) != nil || rt.CanaryService != "" && (rt.Service == name || rt.CanaryService == name) {
			return fmt.Errorf("%w: cannot scale a canary pair", store.ErrConflict)
		}
	}
	return nil
}

func (s *Server) handleScale(w http.ResponseWriter, r *http.Request) {
	grant, delegated := r.Context().Value(promotionKey{}).(promotionGrant)
	if r.TLS == nil || !delegated && !s.adminBearer(r) || !s.allowsScale(r.URL.Path, grant) {
		writeErr(w, 403, errors.New("scale not allowed"))
		return
	}
	if r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		writeErr(w, 400, errors.New("scale takes no query or body"))
		return
	}
	name := r.PathValue("name")
	replicas, _ := strconv.Atoi(r.PathValue("replicas"))
	cur := s.store.Get(spec.KindService, name)
	if !stageTarget(cur) || r.PathValue("uid") != strconv.FormatUint(cur.UID, 10) || r.PathValue("version") != strconv.FormatUint(cur.Version, 10) {
		writeErr(w, 409, errors.New("review a current unmanaged Service"))
		return
	}
	var sp spec.ServiceSpec
	if json.Unmarshal(cur.Spec, &sp) != nil || sp.Every || sp.Rollout != nil && sp.Rollout.Guard != nil || replicas == sp.ReplicaCount() {
		writeErr(w, 400, errors.New("need a changed count on a fixed Service without rollout guard"))
		return
	}
	if sp.Autoscale != nil {
		writeErr(w, 409, errors.New("remove autoscale before a manual scale"))
		return
	}
	// Patch just the count. Validate with current defaults, but don't persist
	// any unrelated default changes from an upgrade.
	var fields map[string]json.RawMessage
	if json.Unmarshal(cur.Spec, &fields) != nil || fields == nil {
		writeErr(w, 400, errors.New("invalid Service"))
		return
	}
	fields["replicas"] = json.RawMessage(r.PathValue("replicas"))
	o := &spec.Object{Meta: cur.Meta}
	o.Spec, _ = json.Marshal(fields)
	if spec.Check(o.Clone()) != nil {
		writeErr(w, 400, errors.New("invalid Service after scaling"))
		return
	}
	b := &store.Batch{Ops: []store.Op{store.Put(o).IfVersion(cur.Version)}, Atomic: true}
	b.BeforeAppend = func() error { return s.checkScaleRoutes(name) }
	if delegated {
		grant.bind(b)
	}
	res, err := s.apply(r.Context(), b)
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	writeJSON(w, res.Objects[0].Version, map[string]int{"replicas": replicas})
}
