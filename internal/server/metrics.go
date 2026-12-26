package server

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// handleMetrics answers in Prometheus's text format: this server's Raft,
// then (from its copy of the store, so any server answers) the cluster's
// nodes, services, jobs, workflow runs, schedules and pools.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	m := &metrics{w: w}
	defer m.flush()
	st := s.raft.Status()
	m.help("nothing_raft_leader", "gauge", "1 on the leading server")
	m.put("nothing_raft_leader", nil, b2f(st.Role == "leader"))
	m.help("nothing_raft_has_leader", "gauge", "1 when this server knows a leader")
	m.put("nothing_raft_has_leader", nil, b2f(st.Leader != ""))
	m.help("nothing_raft_peers", "gauge", "Raft voters")
	m.put("nothing_raft_peers", nil, float64(len(st.Peers)))
	m.help("nothing_raft_term", "counter", "Raft term")
	m.put("nothing_raft_term", nil, float64(st.Term))
	m.help("nothing_raft_applied_index", "counter", "last log entry applied")
	m.put("nothing_raft_applied_index", nil, float64(st.Applied))
	m.help("nothing_raft_last_index", "counter", "last log entry this server has")
	m.put("nothing_raft_last_index", nil, float64(st.LastIndex))
	m.help("nothing_raft_log_syncs_total", "counter", "writes of the Raft log to disk")
	m.put("nothing_raft_log_syncs_total", nil, float64(st.Syncs))
	m.help("nothing_raft_log_sync_seconds_total", "counter", "time the Raft log's writes took: over the syncs, how slow the disk is")
	m.put("nothing_raft_log_sync_seconds_total", nil, st.SyncSeconds)
	m.help("nothing_raft_log_sync_max_seconds", "gauge", "the longest write of the Raft log since this server started")
	m.put("nothing_raft_log_sync_max_seconds", nil, st.SyncMax)
	if s.cfg.CertEnds != nil {
		// A server whose certificate ended is one nobody reaches: said
		// here while there's time to renew it.
		if end := s.cfg.CertEnds(); !end.IsZero() {
			m.help("nothing_tls_certificate_not_after_seconds", "gauge", "when this server's TLS certificate ends, in Unix time")
			m.put("nothing_tls_certificate_not_after_seconds", nil, float64(end.Unix()))
		}
	}
	if silent := s.raft.Silent(); silent != nil {
		// Voters that answered within an election timeout, this one
		// included; tolerance is how many more can go.
		up := 1
		for _, d := range silent {
			if d < s.cfg.HeartbeatTTL {
				up++
			}
		}
		m.help("nothing_raft_failure_tolerance", "gauge", "voters that can fail before writes stop, on the leader")
		m.put("nothing_raft_failure_tolerance", nil, float64(up-(len(st.Peers)/2+1)))
	}

	m.help("nothing_node_ready", "gauge", "1 per node that heartbeats")
	for _, o := range s.list(spec.KindNode) {
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if err != nil {
			continue
		}
		m.put("nothing_node_ready", []string{"node", n.Name, "unschedulable", strconv.FormatBool(n.Spec.Unschedulable || n.Spec.Drain)}, b2f(n.Status.Ready))
	}

	type key struct{ owner, phase string }
	phases := map[key]int{}
	type restart struct {
		owner, name string
		n           int
	}
	var restarts []restart
	for _, o := range s.list(spec.KindInstance) {
		// Only the status counts here: the spec, most of an instance,
		// stays as it is.
		in, err := spec.Decode[struct{}, spec.InstanceStatus](&spec.Object{Meta: o.Meta, Status: o.Status})
		if err != nil {
			continue
		}
		phases[key{in.Owner, cmpOr(in.Status.Phase != "", func() string { return in.Status.Phase }, func() string { return "pending" })}]++
		restarts = append(restarts, restart{in.Owner, in.Name, in.Status.Restarts})
	}
	m.help("nothing_instances", "gauge", "instances by owner and phase")
	for _, k := range sortedKeys(phases, func(k key) string { return k.owner + " " + k.phase }) {
		m.put("nothing_instances", []string{"owner", k.owner, "phase", k.phase}, float64(phases[k]))
	}
	// One series per instance: a sum by owner fell whenever an instance
	// went or came back, and increase() took each fall for a reset,
	// counting the whole sum again as new restarts.
	m.help("nothing_instance_restarts", "counter", "restarts of each instance")
	slices.SortFunc(restarts, func(a, b restart) int { return strings.Compare(a.name, b.name) })
	for _, x := range restarts {
		m.put("nothing_instance_restarts", []string{"owner", x.owner, "name", x.name}, float64(x.n))
	}

	var unplaced []string
	m.help("nothing_service_replicas", "gauge", "wanted, running and ready instances")
	for _, o := range s.list(spec.KindService) {
		// Two fields of the spec: the template, most of it, is passed over.
		sv, err := spec.Decode[struct {
			Replicas *int `json:"replicas"`
			Every    bool `json:"every"`
		}, spec.ServiceStatus](o)
		if err != nil {
			continue
		}
		if !sv.Spec.Every { // on every node it's as many as there are
			wanted := spec.ServiceSpec{Replicas: sv.Spec.Replicas}
			m.put("nothing_service_replicas", []string{"service", sv.Name, "state", "wanted"}, float64(wanted.ReplicaCount()))
		}
		m.put("nothing_service_replicas", []string{"service", sv.Name, "state", "running"}, float64(sv.Status.Replicas))
		m.put("nothing_service_replicas", []string{"service", sv.Name, "state", "ready"}, float64(sv.Status.Ready))
		if waits(sv.Status.Message) {
			unplaced = append(unplaced, spec.KindService+"/"+sv.Name)
		}
	}

	m.help("nothing_job_phase", "gauge", "1 for each job's phase; schedule is the schedule that made it")
	for _, o := range s.list(spec.KindJob) {
		j, err := spec.Decode[spec.JobSpec, spec.JobStatus](o)
		if err != nil {
			continue
		}
		sched, _ := strings.CutPrefix(j.Owner, spec.KindSchedule+"/")
		labels := []string{"name", j.Name, "schedule", sched}
		if run, ok := strings.CutPrefix(j.Owner, spec.KindRun+"/"); ok {
			labels = append(labels, "workflow", j.Labels["workflow"], "run", run)
		}
		m.put("nothing_job_phase", append(labels, "phase", cmpOr(j.Status.Phase != "", func() string { return j.Status.Phase }, func() string { return "pending" })), 1)
		if waits(j.Status.Message) {
			unplaced = append(unplaced, spec.KindJob+"/"+j.Name)
		}
		if !j.Status.Finished.IsZero() {
			m.put("nothing_job_finished_timestamp_seconds", []string{"name", j.Name, "schedule", sched, "phase", j.Status.Phase}, float64(j.Status.Finished.Unix()))
		}
	}
	m.help("nothing_unplaced", "gauge", "1 for a service or job with work no node takes")
	for _, o := range unplaced {
		m.put("nothing_unplaced", []string{"owner", o}, 1)
	}
	m.help("nothing_run_phase", "gauge", "1 for each workflow run's phase")
	var durations [][]string
	var took []float64
	for _, o := range s.list(spec.KindRun) {
		r, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
		if err != nil {
			continue
		}
		m.put("nothing_run_phase", []string{"workflow", r.Spec.Workflow, "run", r.Name, "phase", cmpOr(r.Status.Phase != "", func() string { return r.Status.Phase }, func() string { return "pending" })}, 1)
		if r.Status.Done() && !r.Status.Started.IsZero() {
			durations = append(durations, []string{"workflow", r.Spec.Workflow, "run", r.Name, "phase", r.Status.Phase})
			took = append(took, r.Status.Finished.Sub(r.Status.Started).Seconds())
		}
	}
	m.help("nothing_run_duration_seconds", "gauge", "how long each finished workflow run took")
	for i, l := range durations {
		m.put("nothing_run_duration_seconds", l, took[i])
	}
	m.help("nothing_workflow_last_success_timestamp_seconds", "gauge", "when each workflow's last run to succeed ended: the one to alert on")
	for _, o := range s.list(spec.KindWorkflow) {
		wf, err := spec.Decode[spec.WorkflowSpec, spec.WorkflowStatus](o)
		if err != nil || wf.Status.LastSuccess.IsZero() {
			continue
		}
		m.put("nothing_workflow_last_success_timestamp_seconds", []string{"workflow", wf.Name}, float64(wf.Status.LastSuccess.Unix()))
	}
	m.help("nothing_schedule_last_run_timestamp_seconds", "gauge", "when each schedule last made a job")
	for _, o := range s.list(spec.KindSchedule) {
		sc, err := spec.Decode[spec.ScheduleSpec, spec.ScheduleStatus](o)
		if err != nil || sc.Status.Last.IsZero() {
			continue
		}
		m.put("nothing_schedule_last_run_timestamp_seconds", []string{"schedule", sc.Name}, float64(sc.Status.Last.Unix()))
	}

	m.help("nothing_pool_machines", "gauge", "machines asked for and nodes joined")
	m.help("nothing_pool_estimated_hourly_milliusd", "gauge", "desired machines at the configured hourly price in thousandths of a US dollar")
	m.help("nothing_pool_budget_hourly_milliusd", "gauge", "growth budget in thousandths of a US dollar per hour")
	for _, o := range s.list(spec.KindPool) {
		p, err := spec.Decode[spec.PoolSpec, spec.PoolStatus](o)
		if err != nil {
			continue
		}
		m.put("nothing_pool_machines", []string{"pool", p.Name, "state", "desired"}, float64(p.Status.Desired))
		m.put("nothing_pool_machines", []string{"pool", p.Name, "state", "nodes"}, float64(p.Status.Nodes))
		if b := p.Spec.HourlyBudget; b != nil {
			labels := []string{"pool", p.Name}
			m.put("nothing_pool_estimated_hourly_milliusd", labels, float64(p.Status.Desired)*float64(b.MachineMilliUSD))
			m.put("nothing_pool_budget_hourly_milliusd", labels, float64(b.LimitMilliUSD))
		}
	}
}

// target is one group in Prometheus's HTTP service discovery.
type target struct {
	Targets []string          `json:"targets"`
	Labels  map[string]string `json:"labels"`
}

// handleTargets answers Prometheus's HTTP service discovery: every server
// (job nothing, at /v1/metrics), then every ready instance of a service
// whose labels name a port to scrape, metrics: PORT, with metricsPath
// (no leading slash: label values can't start with one) when it isn't
// /metrics. instance is the node's name. With nodes=PORT, every ready
// node comes first as job node at its IP and PORT, for node_exporter,
// with its labels as label_KEY (anything but a letter, digit or _ in KEY
// becomes _); nodeSelector=a=b,!c keeps only the nodes it matches.
func (s *Server) handleTargets(w http.ResponseWriter, r *http.Request) {
	out := []target{}
	nodePort := 0
	if v := r.URL.Query().Get("nodes"); v != "" {
		p, err := strconv.Atoi(v)
		if err != nil || p < 1 || p > 65535 {
			writeErr(w, http.StatusBadRequest, errors.New("nodes: want a port"))
			return
		}
		nodePort = p
	}
	nodeSel, err := spec.ParseSelector(r.URL.Query().Get("nodeSelector"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	nodes := map[string]*spec.Node{}
	byAddr := map[string]string{}
	for _, o := range s.list(spec.KindNode) {
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if err != nil {
			continue
		}
		nodes[n.Name] = n
		byAddr[n.Status.Address] = n.Name
		if nodePort != 0 && n.Status.Ready && n.Status.IP != "" && nodeSel.Matches(n.Labels) {
			l := map[string]string{"job": "node", "instance": n.Name}
			for k, v := range n.Labels {
				l["label_"+promName(k)] = v
			}
			out = append(out, target{[]string{net.JoinHostPort(n.Status.IP, strconv.Itoa(nodePort))}, l})
		}
	}
	st := s.raft.Status()
	for _, p := range append(slices.Clone(st.Peers), st.Learners...) {
		name := byAddr[p]
		if name == "" {
			name = p
		}
		l := map[string]string{"job": "nothing", "instance": name, "__metrics_path__": "/v1/metrics"}
		if s.cfg.Scheme != "http" {
			l["__scheme__"] = s.cfg.Scheme
		}
		out = append(out, target{[]string{p}, l})
	}
	for _, o := range s.list(spec.KindInstance) {
		// Most instances aren't scraped, which their owner and labels say
		// without a look at the rest; of one that is, the template is
		// passed over.
		svc, ok := strings.CutPrefix(o.Owner, spec.KindService+"/")
		port, scraped := o.Labels["metrics"]
		if !ok || !scraped {
			continue
		}
		in, err := spec.Decode[struct {
			Node    string         `json:"node"`
			Ports   map[string]int `json:"ports"`
			Desired string         `json:"desired"`
		}, spec.InstanceStatus](o)
		if err != nil {
			continue
		}
		n := nodes[in.Spec.Node]
		if n == nil || n.Status.IP == "" || in.Spec.Desired != spec.DesiredRun || !in.Status.Ready {
			continue
		}
		p, ok := in.Spec.Ports[port]
		if !ok {
			continue
		}
		l := map[string]string{"job": svc, "instance": n.Name, "node": n.Name, "nothing_instance": in.Name}
		if path := in.Labels["metricsPath"]; path != "" {
			l["__metrics_path__"] = "/" + strings.TrimPrefix(path, "/")
		}
		for _, role := range in.Status.Roles {
			l["role_"+role] = "true"
		}
		out = append(out, target{[]string{net.JoinHostPort(n.Status.IP, strconv.Itoa(p))}, l})
	}
	writeJSON(w, s.store.Index(), out)
}

// waits is a status message saying placement found no node.
func waits(msg string) bool {
	return strings.HasPrefix(msg, "no node fits") || strings.HasPrefix(msg, "no nodes")
}

func (s *Server) list(kind string) []*spec.Object {
	objs, _ := s.store.List(kind, nil)
	return objs
}

func sortedKeys[K comparable, V any](m map[K]V, by func(K) string) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b K) int { return strings.Compare(by(a), by(b)) })
	return keys
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// metrics gathers the samples and writes them all at flush.
type metrics struct {
	w   io.Writer
	buf []byte
}

func (m *metrics) flush() {
	m.w.Write(m.buf)
	m.buf = m.buf[:0]
}

func (m *metrics) help(name, kind, text string) {
	m.buf = fmt.Appendf(m.buf, "# HELP %s %s\n# TYPE %s %s\n", name, text, name, kind)
}

// labelValue escapes a label's value.
var labelValue = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// put writes one sample; labels are name, value pairs.
func (m *metrics) put(name string, labels []string, v float64) {
	b := append(m.buf, name...)
	if len(labels) > 0 {
		b = append(b, '{')
		for i := 0; i < len(labels); i += 2 {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, labels[i]...)
			b = append(b, '=', '"')
			if val := labels[i+1]; strings.ContainsAny(val, "\\\"\n") {
				b = append(b, labelValue.Replace(val)...)
			} else {
				b = append(b, val...)
			}
			b = append(b, '"')
		}
		b = append(b, '}')
	}
	b = append(b, ' ')
	b = strconv.AppendFloat(b, v, 'g', -1, 64)
	m.buf = append(b, '\n')
}

// promName makes k a Prometheus label name's tail.
func promName(k string) string {
	b := []byte(k)
	for i, c := range b {
		if !(c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9') {
			b[i] = '_'
		}
	}
	return string(b)
}
