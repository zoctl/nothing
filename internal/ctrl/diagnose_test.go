package ctrl

import (
	"reflect"
	"slices"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

func TestExplainPlacement(t *testing.T) {
	v := View{Nodes: map[string]*spec.Node{}, Instances: map[string]*spec.Instance{}, Jobs: map[string]*spec.Job{}}
	for _, name := range []string{"a", "b", "c", "d", "e", "f"} {
		n := &spec.Node{}
		n.Name = name
		n.Status = spec.NodeStatus{Ready: true, CPU: 1000, Memory: 800, Runtimes: []string{"exec"}}
		n.Labels = map[string]string{"rack": name}
		v.Nodes[name] = n
	}
	v.Nodes["b"].Labels["rack"] = "a"
	v.Nodes["c"].Status.Memory = 100
	v.Nodes["d"].Spec.Drain = true
	in := &spec.Instance{}
	in.Owner = "Service/site"
	in.Spec.Node = "a"
	in.Spec.Desired = spec.DesiredRun
	v.Instances["site-a"] = in
	tmpl := &spec.Template{Resources: &spec.Resources{CPU: 100, Memory: 200}}
	tmpl.Placement.FailureDomain = "rack"
	tmpl.Placement.Prefer = spec.Selector{"name": "f"}
	want := []NodeFit{
		{Node: "a", Rejected: "failure domain rack=a already in use", Hint: "use a node in a different failure domain"},
		{Node: "b", Rejected: "failure domain rack=a already in use", Hint: "use a node in a different failure domain"},
		{Node: "c", Rejected: "not enough memory", Hint: "short by 100 MiB; check reservations and node size"},
		{Node: "d", Rejected: "cordoned", Hint: "check the drain or cordon before accepting new work"},
		{Node: "e", Rank: 2}, {Node: "f", Rank: 1},
	}
	got := v.ExplainPlacement(in.Owner, tmpl, false)
	best, _, _ := v.place(in.Owner, tmpl)
	if !slices.Equal(got, want) || best != "f" {
		t.Fatalf("placement %s, trace %+v", best, got)
	}
	j := &spec.Job{}
	j.Status.Maintenance = &spec.MaintenanceStatus{Target: "f"}
	v.Jobs["maint"] = j
	got = v.ExplainPlacement("Job/build", tmpl, false)
	best, _, _ = v.placeExcept("Job/build", tmpl, v.maintenanceReservations())
	if got[5].Rejected != "reserved for maintenance" || best != "b" || got[1].Rank != 1 {
		t.Fatalf("job placement %s, trace %+v", best, got)
	}
	tmpl.Placement.FailureDomain = ""
	got = v.ExplainPlacement(in.Owner, tmpl, true)
	if !got[0].Assigned || got[5].Rejected != "" || got[5].Rank != 0 {
		t.Fatalf("per-node trace %+v", got)
	}
	if !v.Capacity()[5].Maintenance {
		t.Fatal("reservation missing")
	}
	for _, n := range v.Nodes {
		n.Status.Ready = false
	}
	got = v.ExplainPlacement(in.Owner, tmpl, false)
	if len(got) != 6 {
		t.Fatal("missing rejections")
	}
	for _, row := range got {
		if row.Rejected != "not ready" || row.Rank != 0 {
			t.Fatal(row)
		}
	}
}

func TestExplainWorkspaceBlockers(t *testing.T) {
	n := &spec.Node{}
	n.Name, n.Status.Ready = "builder", true
	v := View{Nodes: map[string]*spec.Node{n.Name: n}}
	tmpl := &spec.Template{Workspace: "build", WorkspaceUID: 7, DedicatedWorker: true}
	check := func(reason string) {
		t.Helper()
		got := v.ExplainPlacement("Job/compile", tmpl, false)
		if len(got) != 1 || got[0].Rejected != reason || got[0].Hint == "" {
			t.Fatalf("want %q with a hint, got %+v", reason, got)
		}
	}
	check("requires a dedicated worker")
	n.Status.WorkspaceRun = "build/6"
	check("reserved for workspace build/6")
	n.Status.WorkspaceRun = tmpl.WorkspaceKey()
	check("workspace grant not checked in this report")
	v.Runs = map[string]*spec.WorkflowRun{}
	check("workspace run not active here")
}

func TestCapacityClaims(t *testing.T) {
	v := View{Nodes: map[string]*spec.Node{"a": {}, "b": {}}, Instances: map[string]*spec.Instance{}}
	v.Nodes["a"].Status.Ready = true
	for _, name := range []string{"live", "stopping", "gone", "stable"} {
		in := &spec.Instance{}
		in.Spec.Node = "a"
		in.Spec.Desired = spec.DesiredRun
		in.Spec.Template.Resources = &spec.Resources{CPU: 100, Memory: 50}
		in.Spec.Ports = map[string]int{"low": 80, "first": PortMin, "last": PortMax}
		v.Instances[name] = in
	}
	v.Instances["stopping"].Spec.Desired = spec.DesiredStop
	v.Instances["gone"].Status.Phase = spec.PhaseFailed
	stable := v.Instances["stable"]
	stable.Spec.Node = "c"
	stable.Status.Phase = spec.PhaseLost
	stable.Spec.Ordinal = new(int)
	got := v.Capacity()
	want := []NodeCapacity{
		{Node: "a", State: "ready", ReservedCPU: 200, ReservedMemory: 100, FreePorts: PortMax - PortMin - 1},
		{Node: "b", State: "not ready", FreePorts: PortMax - PortMin + 1},
		{Node: "c", State: "missing", ReservedCPU: 100, ReservedMemory: 50},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("capacity %+v", got)
	}
}
