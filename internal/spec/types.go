package spec

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Template is what runs: a main process or container, optional sidecars
// next to it, and what they share (ports, env, files, volumes, probes,
// placement). Services and jobs both have one.
type Template struct {
	Offline  bool      `json:"offline,omitempty"` // opt-in local recovery for host services
	Run      Run       `json:"run"`
	Sidecars []Sidecar `json:"sidecars,omitempty"`
	Ports    []Port    `json:"ports,omitempty"`
	Env      StringMap `json:"env,omitempty"`
	Files    []File    `json:"files,omitempty"`
	Volumes  []Mount   `json:"volumes,omitempty"`
	Ready    *Probe    `json:"ready,omitempty"`
	Alive    *Probe    `json:"alive,omitempty"`
	// Roles are probes naming what a ready instance is right now, like a
	// database's primary: one that passes primary's probe is also
	// primary.SERVICE in the cluster's DNS.
	Roles     map[string]*Probe `json:"roles,omitempty"`
	Placement Placement         `json:"placement,omitzero"`
	Resources *Resources        `json:"resources,omitempty"`
	Labels    StringMap         `json:"labels,omitempty"` // copied onto the instances
	Stop      *StopPolicy       `json:"stop,omitempty"`
	Partition *PartitionPolicy  `json:"partition,omitempty"`
	// Workspace names the directory a workflow run's jobs share, set by
	// the run when its workflow asks for one.
	Workspace       string `json:"workspace,omitempty"`
	WorkspaceUID    uint64 `json:"workspaceUID,omitempty"`    // Run names can be reused
	DedicatedWorker bool   `json:"dedicatedWorker,omitempty"` // only on Jobs made by a Run
}

func (t *Template) WorkspaceKey() string {
	if t.Workspace == "" || t.WorkspaceUID == 0 {
		return ""
	}
	return t.Workspace + "/" + strconv.FormatUint(t.WorkspaceUID, 10)
}

// Run is one process or container. Exec is a command line, split like a
// shell would without running one, and Args follow it. Image makes it a
// container: Exec replaces the image's entrypoint and command when given;
// without it, Args go to the image's entrypoint in place of its command,
// as with docker run.
type Run struct {
	Exec    string    `json:"exec,omitempty"`
	Image   string    `json:"image,omitempty"`
	Args    []string  `json:"args,omitempty"`
	Runtime string    `json:"runtime,omitempty"` // exec, containerd or container; from Exec and Image when empty
	User    string    `json:"user,omitempty"`
	Dir     string    `json:"dir,omitempty"`
	Fetch   []Fetch   `json:"fetch,omitempty"`
	Env     StringMap `json:"env,omitempty"` // on top of the template's
}

type Sidecar struct {
	Name string `json:"name"`
	Run
}

// Runtime names.
const (
	RuntimeExec       = "exec"
	RuntimeContainerd = "containerd"
	RuntimeContainer  = "container" // Apple's container on macOS
	RuntimeImage      = "image"     // whichever container runtime the node has
)

// RuntimeOf is the runtime a run needs: exec, a named container runtime,
// or "image" for any.
func (r *Run) RuntimeOf() string {
	if r.Runtime != "" {
		return r.Runtime
	}
	if r.Image != "" {
		return RuntimeImage
	}
	return RuntimeExec
}

// Fetch downloads a file into the instance's directory before it starts.
type Fetch struct {
	URL    string `json:"url"`
	SHA256 string `json:"sha256,omitempty"`
	To     string `json:"to,omitempty"`     // directory, relative (default local)
	As     string `json:"as,omitempty"`     // file name; the URL's last segment when empty
	Unpack bool   `json:"unpack,omitempty"` // tar, tar.gz and zip
}

// Port is a named port: dynamic unless Port is set. To is the port inside
// a container that doesn't share the node's network (Apple's container).
type Port struct {
	Name string `json:"name"`
	Port int    `json:"port,omitempty"`
	To   int    `json:"to,omitempty"`
}

// UnmarshalJSON also takes "http" and "http:8080".
func (p *Port) UnmarshalJSON(b []byte) error {
	if s, ok := jsonString(b); ok {
		name, port, ok := strings.Cut(s, ":")
		p.Name = name
		if ok {
			n, err := strconv.Atoi(port)
			if err != nil {
				return fmt.Errorf("port %q: want name or name:number", s)
			}
			p.Port = n
		}
		return nil
	}
	type plain Port
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	return dec.Decode((*plain)(p))
}

// File is written into the instance's directory before start. Content
// takes ${...} references; when what they refer to changes, OnChange says
// what happens: restart (the default), none, or a signal like SIGHUP.
type File struct {
	Path     string `json:"path"`
	Content  string `json:"content"`
	Mode     string `json:"mode,omitempty"` // octal, 0644 by default, 0600 under secrets/
	OnChange string `json:"onChange,omitempty"`
}

// Mount puts a node volume (from the agent's config) at Path.
type Mount struct {
	Volume   string `json:"volume"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"readOnly,omitempty"`
}

// Probe checks an instance: HTTP GET on Path (2xx or 3xx passes) or a TCP
// connect, on Port (a port name; the first port when empty).
type Probe struct {
	HTTP     string   `json:"http,omitempty"`
	TCP      bool     `json:"tcp,omitempty"`
	Port     string   `json:"port,omitempty"`
	Every    Duration `json:"every,omitempty"`    // 10s
	Timeout  Duration `json:"timeout,omitempty"`  // 2s
	Failures int      `json:"failures,omitempty"` // in a row before it counts (3)
	Grace    Duration `json:"grace,omitempty"`    // after start, before probing
}

// Placement picks nodes: Nodes must match, Prefer counts in favour,
// Spread "node" puts no two instances on one node. Domain keys each
// require a nonempty value distinct from the other replicas' values.
type Placement struct {
	Avoid          PressureAvoid    `json:"avoid,omitempty"`
	Nodes          Selector         `json:"nodes,omitempty"`
	Prefer         Selector         `json:"prefer,omitempty"`
	Affinity       *ServiceAffinity `json:"affinity,omitempty"`
	Spread         string           `json:"spread,omitempty"`
	FailureDomain  string           `json:"failureDomain,omitempty"`
	FailureDomains []string         `json:"failureDomains,omitempty"`
	Topology       []TopologySpread `json:"topology,omitempty"`
	Strategy       string           `json:"strategy,omitempty"` // balanced or binpack by projected reservations
}

// Explicit values keep an empty domain in the calculation even after node loss.
type TopologySpread struct {
	Key     string   `json:"key"`
	Values  []string `json:"values"`
	MaxSkew int      `json:"maxSkew"`
}

// DomainKeys returns the hard separation rules in diagnostic order.
func (p *Placement) DomainKeys() []string {
	if p.FailureDomain != "" {
		return []string{p.FailureDomain}
	}
	return p.FailureDomains
}

// ServiceAffinity ranks nodes by the presence of another Service.
type ServiceAffinity struct {
	Service string `json:"service"`
	Mode    string `json:"mode"` // near or avoid
}

// Resources are what an instance reserves on its node. Nodes advertise
// what they have; placement skips nodes without room.
//
// Cgroups enforce CPU and memory only. Memory is a hard
// cap, swap included, and CPU its share of a busy node. Limit raises the
// memory cap above what's reserved, and caps CPU, which is otherwise
// free to use what the node isn't using.
type Resources struct {
	CPU    int    `json:"cpu,omitempty"`    // millicores
	Memory int    `json:"memory,omitempty"` // MiB
	Disk   int32  `json:"disk,omitempty"`   // MiB, placement only
	IOPS   int32  `json:"iops,omitempty"`   // operations per second, placement only
	Limit  *Limit `json:"limit,omitempty"`
}

func (r *Resources) ReservesStorage() bool {
	return r != nil && (r.Disk > 0 || r.IOPS > 0)
}

// Limit is the most an instance may use, in the units of Resources.
type Limit struct {
	CPU    int `json:"cpu,omitempty"`    // millicores; throttled past it
	Memory int `json:"memory,omitempty"` // MiB; killed past it
}

// Caps are what r holds an instance to: CPU in millicores, from Limit
// alone, and Memory in MiB, Limit's or else the reservation. 0 is no cap.
func (r *Resources) Caps() (cpu, memory int) {
	if r == nil {
		return 0, 0
	}
	memory = r.Memory
	if l := r.Limit; l != nil {
		cpu = l.CPU
		if l.Memory > 0 {
			memory = l.Memory
		}
	}
	return cpu, memory
}

// PartitionPolicy bounds how long the supervisor runs a Service without
// confirming its assignment with the leader. Nil keeps running.
type PartitionPolicy struct {
	StopAfter Duration `json:"stopAfter"`
}

type StopPolicy struct {
	Drain   Duration    `json:"drain,omitempty"`   // maximum wait before signalling a ready Service
	Drained *DrainProbe `json:"drained,omitempty"` // optional early completion
	Signal  string      `json:"signal,omitempty"`  // SIGTERM
	Timeout Duration    `json:"timeout,omitempty"` // 30s
}

// DrainProbe needs an explicit HTTP 204, unlike a readiness probe.
type DrainProbe struct {
	HTTP string `json:"http"`
	Port string `json:"port"`
}

// Service keeps instances running: Replicas of them, one on every
// matching node with Every, or ordinals name-0..name-N-1 pinned to their
// first node with Stable.
type ServiceSpec struct {
	Template
	Autoscale     *Autoscale `json:"autoscale,omitempty"`
	PriorityClass string     `json:"priorityClass,omitempty"`
	Preemptible   bool       `json:"preemptible,omitempty"`
	Replicas      *int       `json:"replicas,omitempty"`
	MinAvailable  int        `json:"minAvailable,omitempty"`
	Every         bool       `json:"every,omitempty"`
	Stable        bool       `json:"stable,omitempty"`
	Rollout       *Rollout   `json:"rollout,omitempty"`
	Rebalance     *Rebalance `json:"rebalance,omitempty"`
}

// Rebalance opts a Service into moves based on reserved capacity instead
// of instance counts. MinGain is a drop in percentage points.
type Rebalance struct {
	MinGain  int    `json:"minGain"`
	WhenHigh string `json:"whenHigh,omitempty"` // one placement.avoid condition on the source
}

// Rollout replaces instances of an older generation: up to Surge extra
// instances at once and at most Unavailable fewer ready than Replicas.
// A new instance counts once it has been ready for MinReady.
type Rollout struct {
	Surge       *int          `json:"surge,omitempty"`
	Unavailable int           `json:"unavailable,omitempty"`
	MinReady    Duration      `json:"minReady,omitempty"`
	Guard       *RolloutGuard `json:"guard,omitempty"`
}

// RolloutGuard asks the leader to watch a new generation, not to repair
// later outages of a generation that finished rolling out.
type RolloutGuard struct {
	Timeout Duration `json:"timeout"`
	Observe Duration `json:"observe,omitempty"`
}

func (s *ServiceSpec) ReplicaCount() int {
	if s.Replicas == nil {
		return 1
	}
	return *s.Replicas
}

func (s *ServiceSpec) RolloutPolicy() (surge, unavailable int, minReady time.Duration) {
	surge = 1
	if s.Rollout != nil {
		if s.Rollout.Surge != nil {
			surge = *s.Rollout.Surge
		}
		unavailable = s.Rollout.Unavailable
		minReady = s.Rollout.MinReady.D()
	}
	return
}

// RolloutReady requires the entire fixed replica set, not a mix of
// healthy old copies and unhealthy new ones during a surge.
func RolloutReady(s *Service) bool {
	n := s.Spec.ReplicaCount()
	return !s.Spec.Every && n > 0 && s.Status.Generation == s.Generation && s.Status.Replicas == n && s.Status.Updated == n && s.Status.Ready == n
}

// GuardStatus belongs to the watched generation, including after a
// rollback. The result and the restored spec land in the same Raft write.
type GuardStatus struct {
	UID          uint64    `json:"uid"`
	Generation   uint64    `json:"generation"`
	Deadline     time.Time `json:"deadline"`
	ReadySince   time.Time `json:"readySince,omitzero"`
	FailingSince time.Time `json:"failingSince,omitzero"`
	Result       string    `json:"result,omitempty"`
}

type ServiceStatus struct {
	Guard GuardStatus `json:"guard,omitzero"`

	Generation uint64 `json:"generation,omitempty"` // the spec the instances are moving to
	Replicas   int    `json:"replicas"`             // running
	Ready      int    `json:"ready"`
	Updated    int    `json:"updated"`              // running the current generation
	Recovering int    `json:"recovering,omitempty"` // lost copies still eligible for a recovery-only node
	Message    string `json:"message,omitempty"`
	// Moving is an extra instance started on a preferred node, or on one
	// that evens the nodes out, to take over from one elsewhere once it's
	// ready. Resource moves also name the copy to retire. Moved limits
	// how often preferred and resource moves can start.
	Moving     string    `json:"moving,omitempty"`
	MovingFrom string    `json:"movingFrom,omitempty"`
	Moved      time.Time `json:"moved,omitzero"`
}

// Job runs to completion, again after a failure up to Retries times,
// Backoff apart, each try killed after Deadline. Every runs it once on
// each matching node.
type JobSpec struct {
	Template
	Retries     *int         `json:"retries,omitempty"`
	Backoff     Duration     `json:"backoff,omitempty"`
	Deadline    Duration     `json:"deadline,omitempty"`
	Every       bool         `json:"every,omitempty"`
	Parallel    int          `json:"parallel,omitempty"`
	Maintenance *Maintenance `json:"maintenance,omitempty"`
	// Priority places the job before pending ones with less.
	Priority int `json:"priority,omitempty"`
	// Cancel stops the job's tries and starts no more; it ends
	// cancelled, its logs still there.
	Cancel bool `json:"cancel,omitempty"`
}

func (j *JobSpec) RetryCount() int {
	if j.Retries == nil {
		return 2
	}
	return *j.Retries
}

const (
	JobPending   = "pending"
	JobRunning   = "running"
	JobSucceeded = "succeeded"
	JobFailed    = "failed"
	JobCancelled = "cancelled"
)

type JobStatus struct {
	Generation  uint64             `json:"generation,omitempty"` // of the spec this status is about
	Phase       string             `json:"phase,omitempty"`
	Attempts    int                `json:"attempts,omitempty"`
	Started     time.Time          `json:"started,omitzero"`
	Finished    time.Time          `json:"finished,omitzero"`
	Message     string             `json:"message,omitempty"`
	Maintenance *MaintenanceStatus `json:"maintenance,omitempty"`
}

func (s *JobStatus) Done() bool {
	return s.Phase == JobSucceeded || s.Phase == JobFailed || s.Phase == JobCancelled
}

// Schedule makes a Job from Job on Cron, in Zone (UTC when empty).
// Concurrency forbid skips a run while the last is going, replace
// deletes it, allow runs both. Keep finished jobs stay for their logs.
// With Workflow in place of Job it starts a run of that workflow with
// Inputs, and the workflow's concurrency and keep hold.
type ScheduleSpec struct {
	Cron        string    `json:"cron"`
	Zone        string    `json:"zone,omitempty"`
	Concurrency string    `json:"concurrency,omitempty"`
	Keep        *int      `json:"keep,omitempty"`
	Suspend     bool      `json:"suspend,omitempty"`
	Job         JobSpec   `json:"job,omitzero"`
	Workflow    string    `json:"workflow,omitempty"`
	Inputs      StringMap `json:"inputs,omitempty"`
}

func (s *ScheduleSpec) KeepCount() int {
	if s.Keep == nil {
		return 3
	}
	return *s.Keep
}

type ScheduleStatus struct {
	Last    time.Time `json:"last,omitzero"`
	Next    time.Time `json:"next,omitzero"`
	LastJob string    `json:"lastJob,omitempty"` // or run
	Message string    `json:"message,omitempty"`
}

// Route sends requests for Host (and paths under Path) to a service's
// port, through every agent's ingress. BackendTLS names a Secret with ca,
// cert and key: the ingress then dials the service in TLS, checking its
// certificate for ServerName (the service's DNS name when empty).
type RouteSpec struct {
	Host          string         `json:"host"`
	Path          string         `json:"path,omitempty"`
	Service       string         `json:"service"`
	CanaryService string         `json:"canaryService,omitempty"`
	CanaryPercent int            `json:"canaryPercent,omitempty"`
	CanarySteps   []CanaryStep   `json:"canarySteps,omitempty"`
	CanaryMetrics *CanaryMetrics `json:"canaryMetrics,omitempty"`
	Port          string         `json:"port,omitempty"`
	GRPC          bool           `json:"grpc,omitempty"`
	BackendTLS    string         `json:"backendTLS,omitempty"`
	ServerName    string         `json:"serverName,omitempty"`
	Limits        *RouteLimits   `json:"limits,omitempty"`
	Health        *RouteHealth   `json:"health,omitempty"`
}

// RouteHealth is a GET from each ingress to each ready HTTP backend.
type RouteHealth struct {
	Path    string   `json:"path"`
	Every   Duration `json:"every"`
	Timeout Duration `json:"timeout"`
}

// RouteLimits apply on each ingress, across both Services and all retries.
type RouteLimits struct {
	RequestsPerSecond int32    `json:"requestsPerSecond,omitempty"`
	Burst             int32    `json:"burst,omitempty"`
	MaxInFlight       int32    `json:"maxInFlight,omitempty"`
	BackendTimeout    Duration `json:"backendTimeout,omitempty"`
	FailureThreshold  int32    `json:"failureThreshold,omitempty"`
	OpenFor           Duration `json:"openFor,omitempty"`
}

// Secret values are sealed in the store and shown only to readers that
// ask for them.
type SecretSpec struct {
	Data StringMap `json:"data,omitempty"`
}

type ConfigSpec struct {
	Data StringMap `json:"data,omitempty"`
}

// Node is written by the node's agent (labels and status); Unschedulable
// and Drain are set by people.
type NodeSpec struct {
	Unschedulable bool `json:"unschedulable,omitempty"`
	Drain         bool `json:"drain,omitempty"`
}

type NodeStatus struct {
	RecoveryOnly bool              `json:"recoveryOnly,omitempty"`
	WorkspaceRun string            `json:"workspaceRun,omitempty"` // reserved for exactly this Run name/UID
	Address      string            `json:"address"`                // the agent's API, for logs
	IP           string            `json:"ip"`
	OS           string            `json:"os"`
	Arch         string            `json:"arch"`
	Runtimes     []string          `json:"runtimes,omitempty"`
	Volumes      map[string]string `json:"volumes,omitempty"`
	CPU          int               `json:"cpu,omitempty"`    // millicores
	Memory       int               `json:"memory,omitempty"` // MiB
	Disk         int32             `json:"disk,omitempty"`
	IOPS         int32             `json:"iops,omitempty"`
	Pressure     map[string]string `json:"pressure,omitempty"` // configured conditions only: clear, high or unknown
	// Limits are what the node holds instances to with cgroups: cpu,
	// memory, both or neither.
	Limits            []string     `json:"limits,omitempty"`
	Version           string       `json:"version,omitempty"` // control, or supervisor-only while control is down
	SupervisorVersion string       `json:"supervisorVersion,omitempty"`
	InstalledVersion  string       `json:"installedVersion,omitempty"`
	IdleUpgrade       IdleUpgrade  `json:"idleUpgrade,omitempty"`
	Rescue            RescueStatus `json:"rescue,omitempty"`
	FleetOnly         bool         `json:"fleetOnly,omitempty"`
	Enrolled          bool         `json:"enrolled,omitempty"`
	Ready             bool         `json:"ready"`
	Since             time.Time    `json:"since,omitzero"` // when Ready last changed
	Message           string       `json:"message,omitempty"`
}

func (s *NodeStatus) Has(runtime string) bool {
	for _, r := range s.Runtimes {
		if r == runtime || (runtime == RuntimeImage && r != RuntimeExec) {
			return true
		}
	}
	return false
}

// Instance is one placed copy of a template, like a pod. The controllers
// write the spec; the node running it writes the status.
type InstanceSpec struct {
	Tenant     string `json:"tenant,omitempty"` // set by the scheduler, never a workload label
	Node       string `json:"node"`
	Generation uint64 `json:"generation"` // of the owner's spec
	// The preview Route and Service are created at the same Raft index.
	PreviewUID uint64         `json:"previewUID,omitempty"`
	Ordinal    *int           `json:"ordinal,omitempty"`
	Template   Template       `json:"template"`
	Ports      map[string]int `json:"ports,omitempty"` // host ports
	Restart    string         `json:"restart"`         // always or never
	Deadline   Duration       `json:"deadline,omitempty"`
	Desired    string         `json:"desired"` // run or stop
	Reason     string         `json:"reason,omitempty"`
}

const (
	DesiredRun  = "run"
	DesiredStop = "stop"

	RestartAlways = "always"
	RestartNever  = "never"

	PhasePending   = "pending"
	PhaseRunning   = "running"
	PhaseSucceeded = "succeeded"
	PhaseFailed    = "failed"
	PhaseStopped   = "stopped"
	PhaseLost      = "lost"
)

type InstanceStatus struct {
	Phase        string                `json:"phase,omitempty"`
	Ready        bool                  `json:"ready"`
	ReadySince   time.Time             `json:"readySince,omitzero"`
	Roles        []string              `json:"roles,omitempty"` // the roles whose probes pass, sorted
	Restarts     int                   `json:"restarts,omitempty"`
	RestartCause string                `json:"restartCause,omitempty"` // last counted task restart, not the current message
	ExitCode     int                   `json:"exitCode,omitempty"`
	Message      string                `json:"message,omitempty"`
	Started      time.Time             `json:"started,omitzero"`
	Finished     time.Time             `json:"finished,omitzero"`
	Tasks        map[string]TaskStatus `json:"tasks,omitempty"`
	// Outputs are what a job's try wrote to $NOTHING_OUTPUT, key=value
	// lines, when it succeeded.
	Outputs StringMap `json:"outputs,omitempty"`
}

type TaskStatus struct {
	State    string    `json:"state"` // waiting, running, exited
	Restarts int       `json:"restarts,omitempty"`
	ExitCode int       `json:"exitCode,omitempty"`
	Started  time.Time `json:"started,omitzero"`
	Message  string    `json:"message,omitempty"`
	// Secret object versions used for command and env expansion at start.
	SecretVersions map[string]uint64 `json:"secretVersions,omitempty"`
}

// Terminal phases don't change again.
func (s *InstanceStatus) Terminal() bool {
	switch s.Phase {
	case PhaseSucceeded, PhaseFailed, PhaseStopped, PhaseLost:
		return true
	}
	return false
}

// StringMap is a map of strings that also takes YAML's numbers and bools
// as their text, so `PORT: 8080` works.
type StringMap map[string]string

func (m *StringMap) UnmarshalJSON(b []byte) error {
	// All strings, as stored specs have it, needs no second look.
	var plain map[string]string
	if json.Unmarshal(b, &plain) == nil {
		if plain == nil { // null: empty, as it always was
			plain = map[string]string{}
		}
		*m = plain
		return nil
	}
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	out := make(StringMap, len(raw))
	for k, v := range raw {
		switch v := v.(type) {
		case string:
			out[k] = v
		case nil:
			out[k] = ""
		case float64, bool:
			out[k] = fmt.Sprint(v)
		default:
			return fmt.Errorf("%s: want a string", k)
		}
	}
	*m = out
	return nil
}

// UnmarshalJSON on Selector takes a map like StringMap, or "a=b,c".
func (s *Selector) UnmarshalJSON(b []byte) error {
	if str, ok := jsonString(b); ok {
		sel, err := ParseSelector(str)
		*s = sel
		return err
	}
	var m StringMap
	if err := m.UnmarshalJSON(b); err != nil {
		return err
	}
	*s = Selector(m)
	return nil
}
