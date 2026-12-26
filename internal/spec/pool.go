package spec

import (
	"errors"
	"fmt"
	"time"
)

// Pool is a group of machines a cloud runs, an AWS Auto Scaling group or
// a GCP managed instance group, that the cluster grows when work can't
// be placed and shrinks when its nodes sit idle. Its machines boot an
// agent that joins with the pool's labels.
type PoolSpec struct {
	// Labels mark the pool's nodes; a new machine's agent has them.
	Labels       map[string]string `json:"labels"`
	Min          int               `json:"min,omitempty"`
	Max          int               `json:"max"`
	MaxGrowth    int               `json:"maxGrowth,omitempty"` // demand-driven machines per cooldown, zero for unlimited
	HourlyBudget *PoolBudget       `json:"hourlyBudget,omitempty"`
	// Node is what a new machine offers, to tell whether waiting work
	// would fit on one.
	Node PoolNode `json:"node,omitzero"`
	// Cooldown is the least time between two changes (2m).
	Cooldown Duration `json:"cooldown,omitempty"`
	// Idle is how long a node runs nothing but every-node services
	// before it goes (10m).
	Idle Duration `json:"idle,omitempty"`
	// Drain is how long a leaving node's instances get to stop (5m).
	Drain Duration `json:"drain,omitempty"`
	// Boot is how long a new machine may take to show up as a node
	// (10m); until then it counts as room for waiting work.
	Boot Duration `json:"boot,omitempty"`
	// Servers says the machines are cluster servers: one leaves Raft
	// before it goes, and the pool keeps at least three.
	Servers bool `json:"servers,omitempty"`
	// InstanceLabel is the node label holding the machine's ID in the
	// cloud (instance); the node's name when the label is missing.
	InstanceLabel string `json:"instanceLabel,omitempty"`

	AWS *AWSGroup `json:"aws,omitempty"`
	GCP *GCPGroup `json:"gcp,omitempty"`
}

// PoolBudget prices each machine at a fixed rate in thousandths of a dollar.
// Divide instead of multiplying by the desired count, which can be large.
type PoolBudget struct {
	MachineMilliUSD int32 `json:"machineMilliUSD"`
	LimitMilliUSD   int32 `json:"limitMilliUSD"`
}

// GrowthLimit only constrains increases. Lowering a budget must not tell
// the provider to remove an arbitrary machine.
func (p *PoolSpec) GrowthLimit() int {
	if b := p.HourlyBudget; b != nil {
		if b.MachineMilliUSD <= 0 || b.LimitMilliUSD <= 0 {
			return 0
		}
		return min(p.Max, int(b.LimitMilliUSD/b.MachineMilliUSD))
	}
	return p.Max
}

type PoolNode struct {
	OS       string   `json:"os,omitempty"`   // linux
	Arch     string   `json:"arch,omitempty"` // amd64
	CPU      int      `json:"cpu,omitempty"`  // millicores; unknown when 0
	Memory   int      `json:"memory,omitempty"`
	Disk     int32    `json:"disk,omitempty"`
	IOPS     int32    `json:"iops,omitempty"`
	Runtimes []string `json:"runtimes,omitempty"` // exec and containerd
	Volumes  []string `json:"volumes,omitempty"`
}

// AWSGroup is an Auto Scaling group. Secret holds accessKeyId,
// secretAccessKey and, for temporary keys, sessionToken.
type AWSGroup struct {
	Region string `json:"region"`
	Group  string `json:"group"`
	Secret string `json:"secret"`
}

// GCPGroup is a zonal managed instance group. Secret's key is a service
// account's JSON key.
type GCPGroup struct {
	Project string `json:"project"`
	Zone    string `json:"zone"`
	Group   string `json:"group"`
	Secret  string `json:"secret"`
}

type PoolStatus struct {
	// Desired is how many machines the pool asks the cloud for.
	Desired int       `json:"desired"`
	Nodes   int       `json:"nodes"` // ready nodes
	Changed time.Time `json:"changed,omitzero"`
	// Idle is when each idle node was first seen idle.
	Idle map[string]time.Time `json:"idle,omitempty"`
	// Removing are nodes draining before their machine goes, and since
	// when.
	Removing map[string]time.Time `json:"removing,omitempty"`
	Message  string               `json:"message,omitempty"`
}

type Pool = Typed[PoolSpec, PoolStatus]

func (p *PoolSpec) validate() error {
	if len(p.Labels) == 0 {
		return errors.New("labels: say which nodes are the pool's")
	}
	if err := validLabels(p.Labels); err != nil {
		return err
	}
	if p.Min < 0 || p.Max < p.Min {
		return fmt.Errorf("min %d and max %d: 0 <= min <= max", p.Min, p.Max)
	}
	if p.MaxGrowth < 0 {
		return errors.New("maxGrowth can't be negative")
	}
	if b := p.HourlyBudget; b != nil {
		if b.MachineMilliUSD <= 0 || b.LimitMilliUSD <= 0 {
			return errors.New("hourlyBudget: machineMilliUSD and limitMilliUSD must both be positive")
		}
		if p.GrowthLimit() < p.Min {
			return errors.New("hourlyBudget must cover min machines")
		}
	}
	if p.Servers && p.Min < 3 {
		return errors.New("a pool of servers keeps min at 3 or more")
	}
	if (p.AWS == nil) == (p.GCP == nil) {
		return errors.New("one of aws or gcp")
	}
	if a := p.AWS; a != nil && (a.Region == "" || a.Group == "" || a.Secret == "") {
		return errors.New("aws: region, group and secret")
	}
	if g := p.GCP; g != nil && (g.Project == "" || g.Zone == "" || g.Group == "" || g.Secret == "") {
		return errors.New("gcp: project, zone, group and secret")
	}
	if p.Node.Disk < 0 || p.Node.IOPS < 0 {
		return errors.New("node: disk and iops can't be negative")
	}
	for _, r := range p.Node.Runtimes {
		switch r {
		case RuntimeExec, RuntimeContainerd, RuntimeContainer:
		default:
			return fmt.Errorf("node.runtimes: %q isn't exec, containerd or container", r)
		}
	}
	for d, def := range map[*Duration]time.Duration{&p.Cooldown: 2 * time.Minute, &p.Idle: 10 * time.Minute,
		&p.Drain: 5 * time.Minute, &p.Boot: 10 * time.Minute} {
		if *d < 0 {
			return errors.New("durations can't be negative")
		}
		if *d == 0 {
			*d = Duration(def)
		}
	}
	if p.Node.OS == "" {
		p.Node.OS = "linux"
	}
	if p.Node.Arch == "" {
		p.Node.Arch = "amd64"
	}
	if len(p.Node.Runtimes) == 0 {
		p.Node.Runtimes = []string{RuntimeExec, RuntimeContainerd}
	}
	if p.InstanceLabel == "" {
		p.InstanceLabel = "instance"
	}
	return nil
}
