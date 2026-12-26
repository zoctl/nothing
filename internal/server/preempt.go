package server

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const PreemptPath = "/v1/preempt"

type PreemptRequest struct {
	Service  string `json:"service"`
	Instance string `json:"instance"`
	Approval string `json:"approval,omitempty"`
}

type PreemptResult struct {
	ctrl.Preemption
	Approval  string `json:"approval"`
	Requested bool   `json:"requested"`
}

func ApprovalExpiry(approval string) int64 {
	stamp, digest, ok := strings.Cut(approval, ".")
	n, err := strconv.ParseInt(stamp, 10, 64)
	if !ok || err != nil || n <= 0 || strconv.FormatInt(n, 10) != stamp || !hex256(digest) {
		return 0
	}
	return n
}

func (s *Server) handlePreempt(w http.ResponseWriter, r *http.Request) {
	if r.TLS == nil || s.cfg.Scheme != "https" || !clusterKey(s.cfg.Token) {
		writeErr(w, 403, errors.New("preemption requires authenticated HTTPS"))
		return
	}
	s.onLeader(s.preempt)(w, r)
}

func (s *Server) preempt(w http.ResponseWriter, r *http.Request) {
	var p PreemptRequest
	w.Header().Set("Cache-Control", "no-store")
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if r.URL.RawQuery != "" || dec.Decode(&p) != nil || dec.Decode(new(any)) != io.EOF ||
		spec.ValidName(p.Service, 63) != nil || spec.ValidName(p.Instance, 63) != nil ||
		p.Approval != "" && ApprovalExpiry(p.Approval) == 0 {
		writeErr(w, 400, errors.New("invalid preemption request"))
		return
	}
	result, batch, err := s.preemptionBatch(p)
	if err != nil {
		writeErr(w, 409, err)
		return
	}
	if p.Approval != "" {
		res, err := s.apply(r.Context(), batch)
		if err == nil {
			err = res.Err()
		}
		if err != nil {
			writeErr(w, errCode(err), err)
			return
		}
		result.Requested = true
	}
	writeJSON(w, 0, result)
}

func (s *Server) placementIndex() uint64 {
	return s.store.KindIndex(spec.KindNode, spec.KindInstance, spec.KindService, spec.KindJob, spec.KindPool, spec.KindRoute)
}

func (s *Server) preemptionBatch(p PreemptRequest) (PreemptResult, *store.Batch, error) {
	var result PreemptResult
	index := s.placementIndex()
	v, errs := ctrl.Load(s.store)
	s.controllerClock(v)
	if len(errs) != 0 || v.LeaderTerm == 0 || s.raft.HealthyVoters(min(v.TTL, 5*time.Second)) == 0 {
		return result, nil, errors.New("need a healthy leader and voters")
	}
	s.workerGrants(v)
	plan, ops, err := v.PlanPreemption(p.Service, p.Instance)
	if err != nil {
		return result, nil, err
	}
	expiry := v.Now.Add(time.Minute).Unix()
	if p.Approval != "" {
		expiry = ApprovalExpiry(p.Approval)
	}
	// Pin the reviewed services and replicas between requests, not all
	// unrelated writes in the cluster. Recompute placement on each request.
	mac := hmac.New(sha256.New, s.approvalKey[:])
	fmt.Fprintf(mac, "nothing preemption v1 %d %d\n", v.LeaderTerm, expiry)
	enc := json.NewEncoder(mac)
	enc.Encode(plan)
	deadline := time.Unix(expiry, 0)
	var keyRevision uint64
	for name := range v.PlacementNodes {
		if until := v.Seen[name].Add(v.TTL); until.Before(deadline) {
			deadline = until
		}
		// All grants came from the same read. Keep the append check constant time.
		if grant, worker := v.WorkerGrants[name]; worker {
			keyRevision = grant.Revision
			if grant.Expires.Before(deadline) {
				deadline = grant.Expires
			}
		}
	}
	for _, name := range []string{plan.Service, plan.Owner} {
		svc := v.Services[name]
		_, read := v.ObserveRollout(svc)
		enc.Encode(svc.Version)
		enc.Encode(read)
		for node := range read.Nodes {
			if _, ok := s.cfg.Workers[node]; ok {
				return result, nil, errors.New("cannot rely on a scoped worker for preemption")
			}
		}
	}
	approval := fmt.Sprintf("%d.%x", expiry, mac.Sum(nil))
	if p.Approval != "" && !hmac.Equal([]byte(approval), []byte(p.Approval)) {
		return result, nil, store.ErrConflict
	}
	// Under the Raft append lock the applied prefix is complete. Any new
	// placement, maintenance job, Route or status invalidates this decision.
	check := func() error {
		if s.raft.ReadyTerm() != v.LeaderTerm || s.placementIndex() != index || !time.Now().Before(deadline) ||
			keyRevision != 0 && keyRevision != s.workerKeys.revision.Load() {
			return store.ErrConflict
		}
		return nil
	}
	if err := check(); err != nil {
		return result, nil, err
	}
	result = PreemptResult{Preemption: plan, Approval: approval}
	return result, &store.Batch{Atomic: true, Ops: ops, BeforeAppend: check}, nil
}
