package spec

import "testing"

func TestUpgradeStatus(t *testing.T) {
	n := &Node{Status: NodeStatus{Ready: true, Version: "v2", SupervisorVersion: "v1", InstalledVersion: "v2"}}
	check := func(want string) {
		t.Helper()
		if got := UpgradeStatus(n); got != want {
			t.Fatalf("%+v: got %q want %q", n.Status, got, want)
		}
	}
	check("supervisor differs, policy unknown")
	n.Status.IdleUpgrade = UpgradeManual
	check("manual restart required")
	n.Status.IdleUpgrade = UpgradeHandoff
	check("manual handoff configured")
	n.Status.IdleUpgrade = UpgradeCgroup
	check("waiting: cannot confirm empty node cgroup")
	n.Status.IdleUpgrade = UpgradeTraffic
	check("waiting: ingress or TCP traffic")
	n.Status.IdleUpgrade = UpgradeCheck
	check("waiting: cluster check")
	n.Spec.Drain = true
	check("waiting: draining")
	n.Status.SupervisorVersion = "v2"
	check("versions match")
	n.Status.InstalledVersion = "v3"
	check("waiting: control version")
	n.Status.InstalledVersion = ""
	check("unknown installed version")
	n.Status.Version = "supervisor-only"
	check("waiting: control offline")
	n.Status.Ready = false
	check("offline")
}
