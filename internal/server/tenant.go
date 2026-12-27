package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Tenant reserves static, scoped workers. Neither a selector nor a label
// supplied by a workload or a worker can grant membership.
type Tenant struct {
	Workers []string `json:"workers"`
	Images  []string `json:"images"`
	Jobs    []string `json:"jobs,omitempty"`
	Secrets []string `json:"secrets,omitempty"`
	Configs []string `json:"configs,omitempty"`
}

func (q ServiceNamespace) members(kind string) []string {
	if kind == spec.KindService {
		return q.Services
	}
	if kind == spec.KindJob && q.Isolation != nil {
		return q.Isolation.Jobs
	}
	return nil
}

func (q ServiceNamespace) refs() []string {
	var refs []string
	for _, kind := range []string{spec.KindService, spec.KindJob} {
		for _, name := range q.members(kind) {
			refs = append(refs, kind+"/"+name)
		}
	}
	return refs
}

type tenantPolicy struct {
	owners, workers, sources map[string]string
	namespaces               Namespaces
}

var pinnedImage = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]*\.[a-z0-9-]+(/[a-z0-9][a-z0-9_.-]*)+@sha256:[0-9a-f]{64}$`)

// A generated Job must never collide with a reserved name and prevent
// the rest of the controller batch from committing.
var generatedJobSuffix = regexp.MustCompile(`-[0-9]+$`)

func (c Config) tenantPolicy() (tenantPolicy, error) {
	p := tenantPolicy{namespaces: c.Namespaces, owners: map[string]string{}, workers: map[string]string{}, sources: map[string]string{}}
	for name, q := range c.Namespaces {
		t := q.Isolation
		if t == nil {
			continue
		}
		if !c.Audit || q.MaxCPU <= 0 || q.MaxMemory <= 0 || len(t.Workers) == 0 || len(t.Images) == 0 {
			return p, errors.New("namespace isolation requires audit, maxCPU, maxMemory, workers and images")
		}
		for _, image := range t.Images {
			if !pinnedImage.MatchString(image) {
				return p, errors.New("isolation images require a registry and sha256 digest")
			}
		}
		for _, id := range t.Workers {
			w, ok := c.Workers[id]
			if !ok || w.WorkspaceOnly || w.OS != "linux" || !slices.Equal(w.Runtimes, []string{spec.RuntimeContainerd}) || len(w.Volumes) != 0 || p.workers[id] != "" {
				return p, errors.New("isolation requires exclusive Linux containerd workers without volumes or workspaceOnly")
			}
			p.workers[id] = name
		}
		for _, job := range t.Jobs {
			if spec.ValidName(job, 50) != nil || generatedJobSuffix.MatchString(job) {
				return p, errors.New("invalid isolated Job name")
			}
		}
		for _, ref := range q.refs() {
			if p.owners[ref] != "" {
				return p, errors.New("overlapping isolated workloads")
			}
			p.owners[ref] = name
		}
		for kind, ids := range map[string][]string{spec.KindSecret: t.Secrets, spec.KindConfig: t.Configs} {
			for _, id := range ids {
				ref := kind + "/" + id
				if spec.ValidName(id, 63) != nil || kind == spec.KindSecret && id == CASecret || p.sources[ref] != "" {
					return p, errors.New("invalid or overlapping isolated source")
				}
				p.sources[ref] = name
			}
		}
	}
	return p, nil
}

func (p tenantPolicy) allowed(name string, t *spec.Template) bool {
	if name != "" && (!t.Sandboxed() || !slices.Contains(p.namespaces[name].Isolation.Images, t.Run.Image)) {
		return false
	}
	for _, ref := range t.Refs() {
		if k, n, _, ok := spec.SourceOf(ref); ok && p.sources[k+"/"+n] != name {
			return false
		}
	}
	return true
}

// Recheck the immutable assignment before projecting any keys, including
// assignments restored from a snapshot under a different policy.
func (p tenantPolicy) assignment(in *spec.Instance) bool {
	name := in.Spec.Tenant
	return name == p.workers[in.Spec.Node] && name == p.owners[in.Owner] && (len(p.owners) == 0 || p.allowed(name, &in.Spec.Template))
}

// Also gate scoped reads of pre-policy objects. Managed names cannot be
// taken over by a tenant, even if the template otherwise fits the profile.
func (p tenantPolicy) workload(o *spec.Object) bool {
	name := p.owners[o.Ref()]
	if name != "" && (!stageTarget(o) || len(o.Labels) != 0) {
		return false
	}
	switch o.Kind {
	case spec.KindService:
		var s spec.ServiceSpec
		if json.Unmarshal(o.Spec, &s) != nil || !p.allowed(name, &s.Template) {
			return false
		}
		return name == "" || reflect.DeepEqual(s, spec.ServiceSpec{Template: s.Template, Replicas: s.Replicas})
	case spec.KindJob:
		var j spec.JobSpec
		if json.Unmarshal(o.Spec, &j) != nil || !p.allowed(name, &j.Template) {
			return false
		}
		return name == "" || reflect.DeepEqual(j, spec.JobSpec{Template: j.Template, Retries: j.Retries, Backoff: j.Backoff, Deadline: j.Deadline, Cancel: j.Cancel})
	}
	return false
}

// All writers, including rollback and controller-created instances, pass
// through the same admission check. Stops must still be possible.
func (p tenantPolicy) reservedSecret(name string) bool {
	return p.sources[spec.KindSecret+"/"+name] != ""
}

func (p tenantPolicy) check(b *store.Batch) error {
	if len(p.owners) == 0 {
		return nil
	}
	for _, op := range b.Ops {
		if op.Type != store.OpPut {
			continue
		}
		o := op.Object
		var ok bool
		switch o.Kind {
		case spec.KindRoute:
			var route spec.RouteSpec
			ok = json.Unmarshal(o.Spec, &route) == nil && !p.reservedSecret(route.BackendTLS)
		case spec.KindPool:
			var pool spec.PoolSpec
			ok = json.Unmarshal(o.Spec, &pool) == nil && (pool.AWS == nil || !p.reservedSecret(pool.AWS.Secret)) && (pool.GCP == nil || !p.reservedSecret(pool.GCP.Secret))
		case spec.KindInstance:
			in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
			ok = err == nil && (in.Spec.Desired == spec.DesiredStop || p.assignment(in))
		case spec.KindService, spec.KindJob:
			ok = p.workload(o)
		case spec.KindSchedule:
			var schedule spec.ScheduleSpec
			ok = json.Unmarshal(o.Spec, &schedule) == nil && p.allowed("", &schedule.Job.Template)
		case spec.KindWorkflow, spec.KindRun:
			var w struct {
				Jobs map[string]spec.WorkflowJob `json:"jobs"`
			}
			ok = json.Unmarshal(o.Spec, &w) == nil
			for _, j := range w.Jobs {
				if !p.allowed("", &j.Template) {
					ok = false
					break
				}
			}
		default:
			continue
		}
		if !ok {
			return fmt.Errorf("%s violates namespace isolation", o.Ref())
		}
	}
	return nil
}
