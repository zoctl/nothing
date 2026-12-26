package server

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

func (s *Server) handleCanaryCheck(w http.ResponseWriter, req *http.Request, term uint64, _ bool) {
	pin, err := api.ParseCanaryRead(strings.TrimPrefix(req.URL.Path, "/v1/"))
	if err != nil || req.URL.RawPath != "" || req.URL.RawQuery != "" || req.URL.ForceQuery {
		writeErr(w, http.StatusBadRequest, errors.New("expected canary/NAME/UID/GENERATION"))
		return
	}
	v, errs := ctrl.Load(s.store)
	if len(errs) != 0 {
		writeErr(w, http.StatusInternalServerError, errors.New("incomplete canary view"))
		return
	}
	r := v.Routes[pin.Name]
	if r == nil || r.UID != pin.UID || r.Generation != pin.Generation || len(r.Spec.CanarySteps) == 0 {
		writeErr(w, http.StatusConflict, errors.New("no matching staged Route revision"))
		return
	}
	weight, phase := spec.CanaryTraffic(r)
	result := api.CanaryResult{CanaryRevision: pin, Phase: phase, Weight: weight}
	if phase == "promoted" && weight == 100 && r.Status.Reason == "" {
		result.Confirmed = s.confirmCanary(v, r, term)
	}
	current := s.store.Get(spec.KindRoute, pin.Name)
	if term != s.raft.ReadyTerm() || req.Context().Err() != nil || current == nil || current.Version != r.Version {
		writeErr(w, http.StatusServiceUnavailable, errors.New("retry canary check"))
		return
	}
	writeJSON(w, 0, result)
}

// A promoted Route can still be waiting for the controller to notice a
// failed backend. Recheck both pinned Services before reporting success.
func (s *Server) confirmCanary(v *ctrl.View, r *spec.Route, term uint64) bool {
	s.controllerClock(v)
	primary := samplePool(v, r.Spec.Service, r.Spec.Port)
	canary := samplePool(v, r.Spec.CanaryService, r.Spec.Port)
	if !primary.ready || !canary.ready || primary.pending || canary.pending ||
		primary.revision != r.Status.Primary || canary.revision != r.Status.Canary || canary.backends != r.Status.Backends {
		return false
	}
	if !s.canaryHeartbeats(v, term, primary, canary) {
		return false
	}
	return s.checkCanaryInputs(v, r, primary, canary, true) == nil
}

func (s *Server) canaryHeartbeats(v *ctrl.View, term uint64, pools ...canarySample) bool {
	active := s.activeWorkers()
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for _, pool := range pools {
		for name := range pool.read.Nodes {
			if !s.heartbeatFreshLocked(v.Nodes[name], term, now, active) {
				return false
			}
		}
	}
	return true
}
