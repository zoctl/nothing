package diagnostic

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// Rotation compares object versions, not values. Keep Raft indexes exact in JS.
type Rotation struct {
	Version   uint64              `json:"version,string"`
	Updated   time.Time           `json:"updated,omitzero"`
	Consumers []Consumer          `json:"consumers"`
	Counts    *api.RotationResult `json:"counts,omitempty"`
}

type Consumer struct {
	Instance string `json:"instance"`
	Node     string `json:"node"`
	Task     string `json:"task,omitempty"` // empty for instance files
	Launch   uint64 `json:"launch,string,omitempty"`
	Detail   string `json:"detail"`
}

func rotation(ctx context.Context, c *api.Client, name string) (Rotation, error) {
	instances, err := List[spec.InstanceSpec, spec.InstanceStatus](ctx, c, spec.KindInstance)
	if err != nil {
		return Rotation{}, ReadError("rotation", "instances", err)
	}
	// Fetch only the named object, never with reveal. Discard even the key names.
	var secret spec.Meta
	if _, err := c.Get(ctx, "/v1/objects/Secret/"+name, &secret); err != nil {
		return Rotation{}, ReadError("rotation", "secret metadata", err)
	}
	if secret.Kind != spec.KindSecret || secret.Name != name || secret.Version == 0 {
		return Rotation{}, errors.New("invalid secret metadata")
	}
	r := Rotation{Version: secret.Version, Updated: secret.Updated, Consumers: []Consumer{}}
	for _, id := range slices.Sorted(maps.Keys(instances)) {
		r.Consumers = append(r.Consumers, SecretConsumers(instances[id], name, r.Version)...)
	}
	// Aggregate counts are a separate quorum read. Never infer freshness of
	// an individual task from counts, even if the totals happen to match.
	pin := api.SecretRevision{Name: name, Version: r.Version}
	counts := api.RotationResult{Current: -1, Earlier: -1, Unknown: -1, Files: -1}
	if err := c.DoWithin(ctx, 5*time.Second, "GET", "/v1/"+pin.Read(), nil, &counts); err == nil && counts.SecretRevision == pin && counts.Current >= 0 && counts.Earlier >= 0 && counts.Unknown >= 0 && counts.Files >= 0 {
		r.Counts = &counts
	}
	for i, consumer := range r.Consumers {
		if consumer.Task != "" {
			r.Consumers[i].Detail = "Last report: " + consumer.Detail
		}
	}
	return r, nil
}

// SecretConsumers uses the same launch and file references for the console
// and the leader's count-only observer report.
func SecretConsumers(in *spec.Instance, name string, version uint64) []Consumer {
	if in.Status.Terminal() {
		return nil
	}
	var consumers []Consumer
	uses := func(t spec.Template) bool {
		for _, ref := range t.Refs() {
			if k, n, _, ok := spec.SourceOf(ref); ok && k == spec.KindSecret && n == name {
				return true
			}
		}
		return false
	}
	t := &in.Spec.Template
	row := Consumer{Instance: in.Ref(), Node: in.Spec.Node}
	// The agent expands shared env for every task before per-run overrides.
	shared := uses(spec.Template{Env: t.Env})
	add := func(task string, run spec.Run) {
		if !shared && !uses(spec.Template{Run: run}) {
			return
		}
		x := row
		x.Task = task
		x.Launch, x.Detail = launchVersion(in.Status.Tasks[task], name, version)
		consumers = append(consumers, x)
	}
	add("main", t.Run)
	for _, side := range t.Sidecars {
		add(side.Name, side.Run)
	}
	if uses(spec.Template{Files: t.Files}) {
		row.Detail = "File reference; refresh and reload unverified"
		consumers = append(consumers, row)
	}
	return consumers
}

func launchVersion(s spec.TaskStatus, name string, current uint64) (uint64, string) {
	v := s.SecretVersions[name]
	switch {
	case s.State != "running":
		return 0, "Not reported running"
	case v == 0:
		return 0, "Launch version unknown"
	case v == current:
		return v, "Same version"
	case v < current:
		return v, "Earlier version"
	default:
		return v, "Newer than this read; refresh"
	}
}
