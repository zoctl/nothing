package server

import (
	"errors"
	"net/http"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

const upgradePath = "/v1/upgrade/status"

func (s *Server) handleUpgradeStatus(w http.ResponseWriter, r *http.Request, term uint64, observer bool) {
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
		rows[i].Fresh = s.heartbeatFreshLocked(row.Node, term, now, active)
	}
	s.mu.Unlock()
	if term != s.raft.ReadyTerm() || index != s.store.KindIndex(spec.KindNode) || r.Context().Err() != nil {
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
