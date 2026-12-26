package spec

// RescueStatus is local telemetry, not authority to adopt a workload.
type RescueStatus string

const (
	RescueWaiting  RescueStatus = "waiting"
	RescueDeferred RescueStatus = "deferred"
	RescueSent     RescueStatus = "sent"
	RescueConsumed RescueStatus = "consumed"
)

// IdleUpgrade describes the last local check by a split supervisor. It
// is telemetry only: an idle report never authorizes a restart.
type IdleUpgrade string

const (
	UpgradeManual      IdleUpgrade = "manual"
	UpgradeHandoff     IdleUpgrade = "handoff"
	UpgradeEnabled     IdleUpgrade = "enabled"
	UpgradeWatch       IdleUpgrade = "watch"
	UpgradeAssignments IdleUpgrade = "assignments"
	UpgradeReports     IdleUpgrade = "reports"
	UpgradeRunners     IdleUpgrade = "runners"
	UpgradeControl     IdleUpgrade = "control"
	UpgradePlan        IdleUpgrade = "offline-plan"
	UpgradeCgroup      IdleUpgrade = "cgroup"
	UpgradeCheck       IdleUpgrade = "cluster-check"
	UpgradeTraffic     IdleUpgrade = "traffic"
)

// UpgradeStatus is the same read-only summary in the CLI and web UI.
// Don't infer a successful upgrade from matching process versions alone.
func UpgradeStatus(n *Node) string {
	s := n.Status
	switch {
	case !s.Ready:
		return "offline"
	case s.Version == "supervisor-only":
		return "waiting: control offline"
	case s.SupervisorVersion == "" || s.Version == "":
		return "unknown process versions"
	case s.InstalledVersion == "":
		return "unknown installed version"
	case s.Version != s.InstalledVersion:
		return "waiting: control version"
	case s.Version == s.SupervisorVersion:
		return "versions match"
	case s.IdleUpgrade == UpgradeHandoff:
		return "manual handoff configured"
	case s.IdleUpgrade == UpgradeManual:
		return "manual restart required"
	case s.IdleUpgrade == "":
		return "supervisor differs, policy unknown"
	case n.Spec.Drain:
		return "waiting: draining"
	}
	switch s.IdleUpgrade {
	case UpgradeWatch:
		return "waiting: assignment watch"
	case UpgradeAssignments:
		return "waiting: unfinished or lost assignments"
	case UpgradeReports:
		return "waiting: status delivery"
	case UpgradeRunners:
		return "waiting: local runners"
	case UpgradeControl:
		return "waiting: live control check"
	case UpgradePlan:
		return "waiting: offline plan"
	case UpgradeCgroup:
		return "waiting: cannot confirm empty node cgroup"
	case UpgradeTraffic:
		return "waiting: ingress or TCP traffic"
	case UpgradeCheck:
		return "waiting: cluster check"
	case UpgradeEnabled:
		return "waiting: local check"
	default:
		return "supervisor differs, policy unknown"
	}
}
