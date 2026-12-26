package server

import (
	"errors"
	"net/http"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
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

func (s *Server) handleTrialCheck(w http.ResponseWriter, r *http.Request, term uint64, _ bool) {
	name := r.PathValue("name")
	if spec.ValidName(name, 63) != nil || r.URL.RawQuery != "" || r.URL.ForceQuery {
		writeErr(w, 400, errors.New("expected a node name without query parameters"))
		return
	}
	objects, index := s.store.ListKinds(spec.KindNode, spec.KindInstance)
	// The next watch tracks only these kinds. A global Raft index can be
	// unreachable on an idle cluster, even after a successful quorum read.
	floor := s.store.KindIndex(spec.KindNode, spec.KindInstance, spec.KindSecret, spec.KindConfig, spec.KindRoute)
	if floor > index {
		writeErr(w, 503, errors.New("retry supervisor trial check"))
		return
	}
	result, err := trialCheck(name, objects)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, 404, err)
		return
	}
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	if term != s.raft.ReadyTerm() || r.Context().Err() != nil {
		writeErr(w, 503, errors.New("retry supervisor trial check"))
		return
	}
	result.WatchIndex = floor
	writeJSON(w, index, result)
}

func trialCheck(name string, objects map[string][]*spec.Object) (api.TrialCheck, error) {
	var result api.TrialCheck
	for _, o := range objects[spec.KindNode] {
		if o.Name != name {
			continue
		}
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if err != nil || o.UID == 0 || o.Version == 0 {
			return result, errors.New("invalid trial node")
		}
		result = api.TrialCheck{Node: name, UID: n.UID, Version: n.Version, Cordoned: n.Spec.Unschedulable}
		break
	}
	if result.Node == "" {
		return result, store.ErrNotFound
	}
	count := 0
	for _, o := range objects[spec.KindInstance] {
		in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if err != nil || in.Spec.Node == "" || o.Version == 0 || o.UID == 0 {
			return result, errors.New("invalid trial assignment")
		}
		if in.Spec.Node == name && !finished(&in.Status) {
			count++
		}
	}
	result.Assignments = &count
	return result, nil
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
