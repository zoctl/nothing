package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

const upgradePath = "/v1/upgrade/status"

type upgradeObserverKey struct{}

// Keep the credential out of context descriptions in diagnostics.
type upgradeBearer string

// A follower can have matching versions long after the machines stopped.
// Require a quorum round trip and a heartbeat for this exact Node version.
func (s *Server) handleUpgradeStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	_, observer := r.Context().Value(upgradeObserverKey{}).(upgradeBearer)
	if !clusterKey(s.cfg.Token) || !observer && !s.adminBearer(r) {
		writeErr(w, http.StatusUnauthorized, errors.New("upgrade status requires the cluster token or an upgrade observer"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	term := s.raft.ReadyTerm()
	if term == 0 {
		writeErr(w, http.StatusServiceUnavailable, errStarting)
		return
	}
	if _, err := s.raft.Apply(ctx, nil); err != nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("upgrade quorum not confirmed"))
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
	if observer {
		writeJSON(w, index, observedUpgrades(rows))
		return
	}
	writeJSON(w, index, rows)
}

// Project only the fields the upgrade CLI uses. New Node fields must not
// expand the observer's access, even when an agent reports them.
func observedUpgrades(rows []api.UpgradeNode) []map[string]any {
	out := make([]map[string]any, len(rows))
	for i, row := range rows {
		n := row.Node
		st := n.Status
		out[i] = map[string]any{
			"fresh": row.Fresh,
			"node": map[string]any{
				"kind": n.Kind, "name": n.Name, "version": n.Version,
				"spec": map[string]bool{"drain": n.Spec.Drain},
				"status": map[string]any{
					"ready": st.Ready, "version": st.Version, "supervisorVersion": st.SupervisorVersion,
					"installedVersion": st.InstalledVersion, "idleUpgrade": st.IdleUpgrade,
				},
			},
		}
	}
	return out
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
