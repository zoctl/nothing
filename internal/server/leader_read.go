package server

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

type leaderObserverKey struct{}

// Keep the credential out of context descriptions in diagnostics.
type observerBearer string

func leaderObserverPath(path string) bool {
	return path == upgradePath || strings.HasPrefix(path, "/v1/canary/") || strings.HasPrefix(path, "/v1/rotation/")
}

// A partitioned server can show a successful rollout long after the
// machines stopped. Require a new quorum round trip before sampling.
func (s *Server) quorumRead(read func(http.ResponseWriter, *http.Request, uint64, bool)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		_, observer := r.Context().Value(leaderObserverKey{}).(observerBearer)
		_, promoter := r.Context().Value(promotionKey{}).(promotionGrant)
		deployment := promoter && strings.HasPrefix(r.URL.Path, StagePath+"/") && s.cfg.StageSigner != nil
		if !clusterKey(s.cfg.Token) || !observer && !deployment && !s.adminBearer(r) {
			writeErr(w, http.StatusUnauthorized, errors.New("requires the cluster token or scoped access"))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		term := s.raft.ReadyTerm()
		if term == 0 {
			writeErr(w, http.StatusServiceUnavailable, errStarting)
			return
		}
		if _, err := s.raft.Apply(ctx, nil); err != nil || term != s.raft.ReadyTerm() {
			writeErr(w, http.StatusServiceUnavailable, errors.New("leader quorum not confirmed"))
			return
		}
		read(w, r.WithContext(ctx), term, observer)
	}
}

// Only a heartbeat for this Node version, leader term and current worker
// grant counts. An election grace stamp doesn't establish readiness.
func (s *Server) heartbeatFreshLocked(n *spec.Node, term uint64, now time.Time, active Workers) bool {
	seen := s.beats[n.Name]
	if !n.Status.Ready || !seen.After(s.leaderSince) || now.Sub(seen) >= s.cfg.HeartbeatTTL ||
		n.Version == 0 || s.beatVersions[n.Name] != n.Version || term != s.leaderTerm {
		return false
	}
	if n.Status.Enrolled && !s.cfg.WorkerNetwork.Reserved(n.Name) {
		return false
	}
	if _, worker := s.placement(n.Name); !worker || s.cfg.WorkerKeysFile == "" {
		return true
	}
	key := active[n.Name]
	return key.validAt(now) && key.workspaceRun == n.Status.WorkspaceRun &&
		key.keyRevision == s.workerKeys.revision.Load() && key.TokenSHA256 == s.workerBeats[n.Name]
}
