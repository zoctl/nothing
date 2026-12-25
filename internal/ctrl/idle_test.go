package ctrl

import (
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

func TestSupervisorIdle(t *testing.T) {
	n := &spec.Node{Status: spec.NodeStatus{Ready: true}}
	in := &spec.Instance{Spec: spec.InstanceSpec{Node: "n"}}
	v := &View{Nodes: map[string]*spec.Node{"n": n}, Instances: map[string]*spec.Instance{"i": in}}
	for _, phase := range []string{"", spec.PhasePending, spec.PhaseRunning, spec.PhaseLost} {
		in.Status.Phase = phase
		if v.SupervisorIdle("n") {
			t.Errorf("idle in phase %q", phase)
		}
	}
	in.Status.Phase = spec.PhaseStopped
	if !v.SupervisorIdle("n") || v.SupervisorIdle("other") {
		t.Fatal("stopped or unknown node")
	}
	n.Spec.Drain = true
	if v.SupervisorIdle("n") {
		t.Fatal("drain")
	}
	n.Spec.Drain = false
	v.Jobs = map[string]*spec.Job{"update": {Status: spec.JobStatus{Maintenance: &spec.MaintenanceStatus{Target: "n"}}}}
	if v.SupervisorIdle("n") {
		t.Fatal("maintenance")
	}
}
