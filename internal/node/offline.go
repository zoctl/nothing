package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func (a *Agent) offline(in *spec.Instance) bool {
	if in != nil && in.Spec.Template.Partition != nil {
		return false
	}
	return in != nil && in.UID != 0 && in.Kind == spec.KindInstance && strings.HasPrefix(in.Owner, "Service/") && in.Spec.Template.Offline && in.Spec.Node == a.cfg.Name && in.Spec.Restart == spec.RestartAlways && in.Spec.Desired == spec.DesiredRun && in.Spec.Ordinal == nil && (!in.Status.Terminal() || in.Status.Phase == spec.PhaseLost)
}

func (a *Agent) loadOffline() []*spec.Instance {
	path := filepath.Join(a.cfg.DataDir, "offline.json")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	var list []*spec.Instance
	a.offlinePlan = data
	if err != nil || json.Unmarshal(data, &list) != nil {
		a.cfg.Logf("cannot read offline plan: %s", path)
		return nil
	}
	return list
}

// This isn't a full watch: no sweep, status replay, Secrets or workspaces.
// The first complete watch keeps, replaces or stops these runners by UID.
func (a *Agent) restoreOffline(ctx context.Context, list []*spec.Instance) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, in := range list {
		if a.offline(in) && a.runners[in.Name] == nil {
			a.cfg.Logf("starting %s offline", in.Name)
			a.startRunner(ctx, in, time.Time{})
		}
	}
}

func (a *Agent) saveOffline(instances []*spec.Instance) {
	var list []*spec.Instance
	for _, in := range instances {
		if a.offline(in) {
			list = append(list, &spec.Instance{Meta: spec.Meta{Kind: in.Kind, Name: in.Name, Owner: in.Owner, UID: in.UID}, Spec: in.Spec})
		}
	}
	if len(list) == 0 && a.offlinePlan == nil {
		return
	}
	slices.SortFunc(list, func(a, b *spec.Instance) int { return strings.Compare(a.Name, b.Name) })
	data, err := json.Marshal(list)
	if err == nil && bytes.Equal(a.offlinePlan, data) {
		return
	}
	path := filepath.Join(a.cfg.DataDir, "offline.json")
	if err == nil {
		err = writeFresh(path+".new", data, 0600)
	}
	if err == nil {
		err = os.Rename(path+".new", path)
	}
	if err != nil {
		a.cfg.Logf("saving offline plan: %v", err)
		// Prefer missing a boot to replaying a revoked assignment.
		if e := os.Remove(path); e != nil && !errors.Is(e, os.ErrNotExist) {
			a.cfg.Logf("removing stale offline plan: %v", e)
		}
		a.offlinePlan = nil
		return
	}
	a.offlinePlan = data
}
