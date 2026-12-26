package server

import (
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestRecoveryReset(t *testing.T) {
	st := store.New()
	node := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "a"}, Spec: spec.NodeSpec{Unschedulable: true}, Status: spec.NodeStatus{Ready: true, Address: "10.0.0.1:4650", IP: "10.0.0.1"}}
	job := &spec.Job{Meta: spec.Meta{Kind: spec.KindJob, Name: "maintenance"}, Spec: spec.JobSpec{Maintenance: &spec.Maintenance{}}, Status: spec.JobStatus{Phase: spec.JobRunning, Generation: 1}}
	pool := &spec.Object{Meta: spec.Meta{Kind: spec.KindPool, Name: "workers"}}
	svc := &spec.Service{Meta: spec.Meta{Kind: spec.KindService, Name: "web"}, Status: spec.ServiceStatus{Recovering: 1, Message: "pending"}}
	ops := []store.Op{store.Put(node.Object()), store.Put(job.Object()), store.Put(pool), store.Put(svc.Object())}
	for _, phase := range []string{spec.PhasePending, spec.PhaseRunning, spec.PhaseLost, spec.PhaseSucceeded} {
		in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: phase}, Spec: spec.InstanceSpec{Node: "a", Desired: spec.DesiredRun}, Status: spec.InstanceStatus{Phase: phase, Ready: phase == spec.PhaseRunning, Outputs: spec.StringMap{"item": "saved"}}}
		ops = append(ops, store.Put(in.Object()))
	}
	st.Apply(1, store.Encode(&store.Batch{Ops: ops, Audit: "controller"}))
	next := strings.Repeat("cd", 32)
	if _, err := RecoveryBatch(st, "old", next, RecoveryOmissions{}); err == nil || !strings.Contains(err.Error(), "-omit-pools") {
		t.Fatal("silently recovered or removed a Pool")
	}
	b, err := RecoveryBatch(st, "old", next, RecoveryOmissions{Pools: true})
	if err != nil {
		t.Fatal(err)
	}
	if !b.Atomic || len(b.Ops) != 7 || st.Get(pool.Kind, pool.Name) == nil {
		t.Fatal("bad plan or source changed")
	}
	r, ok := st.Apply(2, store.Encode(b)).(*store.Result)
	if !ok || r.Err() != nil || st.Get(pool.Kind, pool.Name) != nil {
		t.Fatal("could not apply recovery")
	}
	page := st.Audit()
	if len(page.Records) != len(ops)+len(b.Ops)+1 || page.Records[len(page.Records)-1].Action != "recover" {
		t.Fatal("lost recovery boundary")
	}
	for _, e := range page.Records[len(ops):] {
		if e.Actor != "recovery" || e.Index != 2 {
			t.Fatal("wrong recovery actor or index")
		}
	}
	n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](st.Get(node.Kind, node.Name))
	if err != nil || n.Status.Ready || n.Status.Address != "" || n.Status.IP != "" || !n.Spec.Unschedulable {
		t.Fatal("stale node or lost cordon")
	}
	j, err := spec.Decode[spec.JobSpec, spec.JobStatus](st.Get(job.Kind, job.Name))
	if err != nil || j.Status.Generation != j.Generation || j.Status.Phase != spec.JobCancelled {
		t.Fatal("maintenance could resume")
	}
	web, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](st.Get(svc.Kind, svc.Name))
	if err != nil || web.Status.Recovering != 0 || web.Status.Message != "pending" {
		t.Fatal("stale replacement or lost Service status")
	}
	instances, _ := st.List(spec.KindInstance, nil)
	for _, o := range instances {
		in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if err != nil || in.Spec.Node != "a" || in.Status.Ready {
			t.Fatal("invalid instance")
		}
		if in.Name == spec.PhaseSucceeded {
			if in.Version != 1 || in.Status.Outputs["item"] != "saved" {
				t.Fatal("lost finished job output")
			}
		} else if in.Status.Phase != spec.PhaseStopped || in.Status.Finished.IsZero() {
			t.Fatal("old assignment could run")
		}
	}
}

func TestRecoveryCredentials(t *testing.T) {
	st := store.New()
	next := strings.Repeat("cd", 32)
	for _, pair := range [][2]string{{"", next}, {next, next}, {"old", ""}, {"old", strings.Repeat("0", 64)}, {"old", "not-a-token"}, {"worker-v1." + next, next}} {
		if _, err := RecoveryBatch(st, pair[0], pair[1], RecoveryOmissions{}); err == nil {
			t.Fatal("accepted invalid recovery tokens")
		}
	}
	secret := &spec.Object{Meta: spec.Meta{Kind: spec.KindSecret, Name: "app"}, Spec: []byte(`{"data":{"key":"value"}}`)}
	st.Apply(1, store.Encode(&store.Batch{Ops: []store.Op{store.Put(secret)}}))
	if _, err := RecoveryBatch(st, "old", next, RecoveryOmissions{}); err == nil {
		t.Fatal("accepted unsealed Secret")
	}
}
