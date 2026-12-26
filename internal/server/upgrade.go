package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// A follower can have matching versions long after the machines stopped.
// Require a quorum round trip and a heartbeat for this exact Node version.
func (s *Server) handleUpgradeStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	term := s.raft.ReadyTerm()
	if term == 0 {
		writeErr(w, http.StatusServiceUnavailable, errStarting)
		return
	}
	if _, err := s.raft.Apply(ctx, nil); err != nil {
		writeErr(w, http.StatusServiceUnavailable, err)
		return
	}
	objects, index := s.store.List(spec.KindNode, nil)
	rows := make([]api.UpgradeNode, len(objects))
	for i, o := range objects {
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, errors.New("invalid Node status"))
			return
		}
		rows[i].Node = n
	}
	active := s.activeWorkers()
	s.mu.Lock()
	now := time.Now()
	for i, row := range rows {
		rows[i].Fresh = s.upgradeFreshLocked(row.Node, term, now, active)
	}
	s.mu.Unlock()
	if term != s.raft.ReadyTerm() || index != s.store.KindIndex(spec.KindNode) || ctx.Err() != nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("retry upgrade check"))
		return
	}
	writeJSON(w, index, rows)
}

func (s *Server) upgradeFreshLocked(n *spec.Node, term uint64, now time.Time, active Workers) bool {
	seen := s.beats[n.Name]
	if !n.Status.Ready || !seen.After(s.leaderSince) || now.Sub(seen) >= s.cfg.HeartbeatTTL ||
		n.Version == 0 || s.upgradeBeats[n.Name] != n.Version || term != s.leaderTerm {
		return false
	}
	if _, worker := s.cfg.Workers[n.Name]; !worker || s.cfg.WorkerKeysFile == "" {
		return true
	}
	key := active[n.Name]
	return key.validAt(now) && key.workspaceRun == n.Status.WorkspaceRun &&
		key.keyRevision == s.workerKeys.revision.Load() && key.TokenSHA256 == s.workerBeats[n.Name]
}
