package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Handoff transfers an owned child, never one found by scanning the host.
// Replace either execs in place or sends a checkpoint to a live subreaper.
type Handoff struct {
	Service  string
	Request  <-chan os.Signal
	Replace  func(context.Context, Transfer) error
	Incoming *Transfer
	Rescue   bool
	// BeforeSync raises the subreaper's minimum leader index before
	// reconciling a newer view. Nil after the one takeover.
	BeforeSync func(uint64) error
	proc       string // tests supply a private proc tree
}

// Transfer crosses a private pipe or socket. The new image gets the
// assignment from the leader, not from this record or a writable workdir.
type Transfer struct {
	Index, NodeUID   uint64
	Instance, Launch [32]byte
	Log              logIdentity
	PID              int
	Container        containerIdentity
	FD               int                         `json:"-"` // incoming only
	PassOutput       func(func(int) error) error `json:"-"` // outgoing only
}

func (h *Handoff) accepts(in *spec.Instance) bool {
	if h == nil || in.Owner != spec.KindService+"/"+h.Service {
		return false
	}
	s := &in.Spec
	t := &s.Template
	return s.Restart == spec.RestartAlways && s.Deadline == 0 && s.PreviewUID == 0 &&
		transferRun(t.Run) &&
		!t.Offline && t.Partition == nil && t.Workspace == "" && t.WorkspaceUID == 0 && len(t.Sidecars) == 0 &&
		len(t.Roles) == 0 && len(t.Files) == 0 && len(t.Volumes) == 0 && len(t.Run.Fetch) == 0 && len(t.Refs()) == 0
}

func (a *Agent) handoffView(ctx context.Context, floor uint64) (*supervisorView, error) {
	if floor == 0 || !a.cfg.RequireEmptyCgroup || a.cg == nil || !a.noOfflinePlan() {
		return nil, errors.New("need a prior watch, required cgroups and no offline plan")
	}
	var v supervisorView
	if err := a.inspectSupervisor(ctx, &v); err != nil {
		return nil, err
	}
	return a.checkedHandoffView(&v, floor)
}

func (a *Agent) checkedHandoffView(v *supervisorView, floor uint64) (*supervisorView, error) {
	if v.index < floor || v.node.Spec.Drain || !v.node.Status.Ready || len(v.live) != 1 {
		return nil, errors.New("expected a current, ready cordoned node with one live assignment")
	}
	in := v.live[0]
	s := &in.Status
	main := s.Tasks["main"]
	if !a.cfg.Handoff.accepts(in) || spec.ValidName(in.Name, 253) != nil || in.Spec.Generation == 0 || in.Spec.Desired != spec.DesiredRun ||
		s.Phase != spec.PhaseRunning || !s.Ready || s.Started.IsZero() || !s.Finished.IsZero() || len(s.Roles) != 0 ||
		len(s.Tasks) != 1 || main.State != "running" || main.Started.IsZero() || len(main.SecretVersions) != 0 {
		return nil, errors.New("expected one ready instance of the configured Service")
	}
	return v, nil
}

// Read only: instance() would rewrite limits and leaf() would kill the run.
// Require the entire subtree, not just a PID that matches a display name.
func (a *Agent) handoffGroup(in *spec.Instance, pid int) (*cgroup, error) {
	c := a.cg
	id := "nothing-" + in.Name + "-main"
	dir := filepath.Join(c.mount, c.base)
	g := &cgroup{dir: filepath.Join(dir, in.Name), rel: c.base + "/" + in.Name, memory: limitsOf(in.Spec.Template.Resources).Memory}
	proc := a.cfg.Handoff.proc
	if proc == "" {
		proc = "/proc"
	}
	data, err := os.ReadFile(filepath.Join(proc, strconv.Itoa(pid), "cgroup"))
	if err != nil || strings.TrimSuffix(string(data), "\n") != "0::"+g.path(id) {
		return nil, errors.New("child outside its expected cgroup")
	}
	for _, child := range []string{in.Name, id, ""} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if e.IsDir() && e.Name() != child {
				return nil, errors.New("unexpected cgroup in node subtree")
			}
		}
		want := ""
		if child == "" {
			want = strconv.Itoa(pid)
		}
		b, err := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
		if err != nil || strings.TrimSpace(string(b)) != want {
			return nil, errors.New("expected only the main process in node subtree")
		}
		dir = filepath.Join(dir, child)
	}
	return g, nil
}

// Called between reconciliations. Freeze reports, runner state and the
// handle together, in that order. The child itself can still exit.
func (a *Agent) handoff(ctx context.Context, floor uint64) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	v, err := a.handoffView(ctx, floor)
	if err != nil {
		return err
	}
	return a.transferChild(ctx, v)
}

func (a *Agent) recordCheckpoint(err error) {
	var sent time.Time
	if err == nil {
		sent = time.Now()
	}
	a.lastCheckpoint.Store(&sent)
}

func (a *Agent) rescueState() spec.RescueStatus {
	h := a.cfg.Handoff
	if h == nil || !h.Rescue {
		return ""
	}
	// The parent doesn't heartbeat until adoption succeeds.
	if h.Incoming != nil {
		return spec.RescueConsumed
	}
	sent := a.lastCheckpoint.Load()
	if sent == nil {
		return spec.RescueWaiting
	}
	// A stalled leader watch can outlive several five-second attempts.
	// Expire locally rather than writing a new timestamp to Raft each time.
	if sent.IsZero() || time.Since(*sent) >= 30*time.Second {
		return spec.RescueDeferred
	}
	return spec.RescueSent
}

// The strict supervisor watch is already a full leader read. Don't make
// a second request or interrupt a long poll to refresh a checkpoint.
func (a *Agent) checkpoint(ctx context.Context, w *Watch, floor uint64) error {
	if floor == 0 || !a.cfg.RequireEmptyCgroup || a.cg == nil || !a.noOfflinePlan() {
		return errors.New("need a prior watch, required cgroups and no offline plan")
	}
	var view supervisorView
	if err := a.supervisorObjects(ctx, w, &view); err != nil {
		return err
	}
	v, err := a.checkedHandoffView(&view, floor)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return a.transferChild(ctx, v)
}

func (a *Agent) transferChild(ctx context.Context, v *supervisorView) error {
	in := v.live[0]
	seen := a.seen[seenKey{spec.KindNode, a.cfg.Name}]
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.runners[in.Name]
	if seen.uid != v.node.UID || r == nil || len(a.runners) != 1 || len(a.partitions) != 0 || len(a.dirty) != 0 || a.sending != 0 || a.closing {
		return errors.New("node changed, other runners or reports outstanding")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	tk := r.tasks["main"]
	if r.uid != in.UID || r.gen != in.Spec.Generation || r.in.Version != in.Version || r.isStopped() || r.leaving || r.again || r.deleted || tk == nil || len(r.tasks) != 1 {
		return errors.New("runner changed or stopping")
	}
	// Compare wire timestamps without monotonic readings. Include the entire
	// local spec and status, not just the last watch's task restart counts.
	local := *r.in
	local.Status = r.status
	b, err := json.Marshal(local)
	if err != nil {
		return err
	}
	remote, err := json.Marshal(in)
	if err != nil || !bytes.Equal(b, remote) {
		return errors.New("leader and runner disagree")
	}
	tk.mu.Lock()
	defer tk.mu.Unlock()
	h := tk.h
	if h == nil || h.output == nil || tk.restarting || tk.ended || !tk.started.Equal(in.Status.Tasks["main"].Started) {
		return errors.New("main task changed or not transferable")
	}
	pid := h.cmd.Process.Pid
	identity, taskPID, err := a.inspectChild(ctx, in, pid, h.attached)
	if err != nil {
		return err
	}
	g, err := a.handoffGroup(in, taskPID)
	if err != nil {
		return err
	}
	if r.cg == nil || *g != *r.cg {
		return errors.New("runner cgroup changed")
	}
	if err := checkLogDir(r.dir, tk.log.identity); err != nil {
		return err
	}
	if pgid, err := syscall.Getpgid(pid); err != nil || pgid != pid || h.cmd.Process.Signal(syscall.Signal(0)) != nil {
		return errors.New("main process gone or group changed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return a.cfg.Handoff.Replace(ctx, Transfer{
		Index: v.floor, NodeUID: v.node.UID,
		Instance: sha256.Sum256(b), Launch: sha256.Sum256([]byte(tk.sig)),
		Log: tk.log.identity, PID: pid, Container: identity,
		PassOutput: func(exec func(int) error) error { return h.output.handoff(ctx, exec) },
	})
}

func (a *Agent) adopt(ctx, runs context.Context, x *Transfer) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	v, err := a.handoffView(ctx, x.Index)
	if err != nil {
		return err
	}
	in := v.live[0]
	b, err := json.Marshal(in)
	if err != nil || v.node.UID != x.NodeUID || sha256.Sum256(b) != x.Instance {
		return errors.New("node or assignment changed across exec")
	}
	r := newRunner(a, in)
	ac, err := a.inheritedContainer(in, x.Container)
	if err != nil {
		return err
	}
	identity, taskPID, err := a.inspectChild(ctx, in, x.PID, ac)
	if err != nil || identity != x.Container {
		return errors.New("container identity changed across exec")
	}
	r.cg, err = a.handoffGroup(in, taskPID)
	if err != nil {
		return err
	}
	run := &in.Spec.Template.Run
	tk := &task{name: "main", run: run, rt: a.runtimeFor(run), started: in.Status.Tasks["main"].Started}
	if tk.rt == nil {
		return errors.New("runtime unavailable")
	}
	tk.log, err = handoffLog(r.dir, a.cfg.LogMax, &x.Log)
	if err != nil {
		return err
	}
	l, err := r.launchFor(in, tk)
	if err != nil || !l.transfer || sha256.Sum256([]byte(l.signature())) != x.Launch {
		tk.log.Close()
		return errors.New("launch changed across exec")
	}
	if err := ctx.Err(); err != nil {
		tk.log.Close()
		return err
	}
	p, pipe, err := inheritedChild(x.PID, x.FD)
	if err != nil {
		tk.log.Close()
		return fmt.Errorf("inherited child: %w", err)
	}
	if ac != nil {
		l.attached = ac
		key := imageKey(tk.rt, run.Image)
		a.holdImage(key)
		r.images[key] = true
	}
	tk.sig = l.signature()
	tk.h = resumeChild(p, pipe, l)
	r.tasks[tk.name] = tk
	x.Index = v.floor
	a.mu.Lock()
	a.runRunner(runs, r)
	a.mu.Unlock()
	a.cfg.Logf("supervisor handoff: resumed %s pid %d", in.Name, x.PID)
	return nil
}
