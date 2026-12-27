package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// runner runs one instance: its files, fetches, main run and sidecars,
// restarts and probes, and reports its status.
type runner struct {
	a        *Agent
	name     string
	uid      uint64
	gen      uint64 // the generation of the template it runs
	transfer bool   // decided from the launch template, not later watches
	dir      string
	done     chan struct{}

	mu         sync.Mutex
	in         *spec.Instance // latest from the servers
	status     spec.InstanceStatus
	tasks      map[string]*task
	files      map[string]string // path: content last written
	images     map[string]bool   // the images its runs hold (imageKey); run's alone
	stopped    chan struct{}     // closed when told to stop
	drainUntil time.Time
	drainHTTP  http.RoundTripper
	skipDrain  chan struct{} // a deletion or replacement cuts a planned drain short
	why        string
	deleted    bool // gone from the servers: forget it once it's stopped
	again      bool // stopping for a runner with the instance's new template, see renew
	leaving    bool // readiness and roles withdrawn, whatever a probe says
	reload     chan struct{}
	alive      int // probe failures in a row
	// cg is the instance's cgroup, set before its runs start: nil on a
	// node without them.
	cg *cgroup
}

// task is one run (main or a sidecar) and its restarts.
type task struct {
	name string
	run  *spec.Run
	rt   Runtime
	log  *rotator

	mu           sync.Mutex
	h            *handle
	started      time.Time // ties the handle to the reported start across handoff
	restarting   bool
	why          string // what the restart under way is for
	probeRestart bool   // requested by a failed liveness check
	ended        bool   // stopAll has been: a run started after it is stopped at once
	sig          string // env and args of the running start
}

// signature is what a secret or config change can alter in a start.
func (l *launch) signature() string {
	keys := make([]string, 0, len(l.Env))
	for k := range l.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k + "=" + l.Env[k] + "\x00")
	}
	for _, a := range l.Args {
		b.WriteString(a + "\x01")
	}
	return b.String()
}

func newRunner(a *Agent, in *spec.Instance) *runner {
	// Its own tasks: the instance is kept as it was decoded, for the
	// syncs to come, and nothing may change it.
	status := in.Status
	status.Tasks = maps.Clone(in.Status.Tasks)
	// Never attribute a previous supervisor's launches to this runner.
	for name, ts := range status.Tasks {
		ts.SecretVersions = nil
		status.Tasks[name] = ts
	}
	return &runner{a: a, name: in.Name, uid: in.UID, gen: in.Spec.Generation, in: in, status: status,
		transfer:  a.cfg.Handoff.accepts(in),
		drainHTTP: drainTransport,
		dir:       filepath.Join(a.cfg.DataDir, "instances", in.Name),
		done:      make(chan struct{}), stopped: make(chan struct{}), reload: make(chan struct{}, 1),
		tasks: map[string]*task{}, files: map[string]string{}, images: map[string]bool{}}
}

// update takes a new version of the instance from the servers. Requires a.mu.
func (r *runner) update(in *spec.Instance) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.in = in
	if in.Spec.Desired == spec.DesiredRun {
		return
	}
	if in.Spec.Desired != spec.DesiredStop || in.Status.Terminal() {
		r.stopLocked(in.Spec.Reason)
		return
	}
	if r.isStopped() {
		return // a watch refresh must not extend or cut short the drain
	}
	t := &in.Spec.Template
	if t.Stop != nil && t.Stop.Drain > 0 && t.Partition == nil && !t.Offline &&
		strings.HasPrefix(in.Owner, spec.KindService+"/") && r.status.Phase == spec.PhaseRunning && r.status.Ready {
		r.drainUntil = time.Now().Add(t.Stop.Drain.D())
		r.skipDrain = make(chan struct{})
		r.leaving = true
		r.status.Ready, r.status.Roles, r.status.ReadySince = false, nil, time.Time{}
		r.status.Message = "draining: " + in.Spec.Reason
		st := r.status
		st.Tasks = maps.Clone(st.Tasks)
		r.a.reportLocked(r.name, r.uid, st)
	}
	r.why = in.Spec.Reason
	close(r.stopped)
}

func (r *runner) stop(why string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopLocked(why)
}

func (r *runner) stopLocked(why string) {
	if r.skipDrain != nil {
		close(r.skipDrain)
		r.skipDrain = nil
	}
	if !r.isStopped() {
		r.why = why
		close(r.stopped)
	}
}

// Only a running main process can have requests to finish. Keep watching
// exits during the wait, but don't restart a run that's on its way out.
func (r *runner) waitDrain(ctx context.Context, in *spec.Instance) {
	r.mu.Lock()
	skip, until := r.skipDrain, r.drainUntil
	r.mu.Unlock()
	if skip == nil {
		return
	}
	main := r.tasks["main"]
	main.mu.Lock()
	h, restarting := main.h, main.restarting
	main.mu.Unlock()
	if h == nil || restarting {
		return
	}
	ctx, cancel := context.WithDeadline(ctx, until)
	defer cancel()
	// Use the launch assignment, not a later watch's port or probe. Never
	// put an HTTP round trip in the way of a stop, even at the deadline.
	if s := in.Spec.Template.Stop; s != nil && s.Drained != nil && time.Until(until) > drainPropagation {
		p := s.Drained
		ip, port := r.a.cfg.IP, in.Spec.Ports[p.Port]
		if net.ParseIP(ip) != nil && port > 0 && port <= 65535 && strings.HasPrefix(p.HTTP, "/") {
			url := "http://" + net.JoinHostPort(ip, strconv.Itoa(port)) + p.HTTP
			go pollDrained(ctx, r.drainHTTP, url, cancel)
		}
	}
	select {
	case <-ctx.Done():
	case <-skip:
	case <-h.exited:
	}
}

// Leave one default DNS TTL for withdrawal. This isn't an acknowledgment
// from other agents: the application must also refuse new work.
const drainPropagation = 5 * time.Second

// RoundTrip directly: no redirects, environment proxy or idle connections.
var drainTransport = &http.Transport{
	DialContext:            (&net.Dialer{Timeout: time.Second}).DialContext,
	DisableKeepAlives:      true,
	DisableCompression:     true,
	MaxResponseHeaderBytes: 16 << 10,
}

func pollDrained(ctx context.Context, transport http.RoundTripper, url string, drained context.CancelFunc) {
	timer := time.NewTimer(drainPropagation)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if checkDrained(ctx, transport, url) {
			drained()
			return
		}
		timer.Reset(time.Second)
	}
}

func checkDrained(ctx context.Context, transport http.RoundTripper, url string) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil || ctx.Err() != nil {
		return false
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusNoContent && ctx.Err() == nil
}

// leave is the agent stopping: the instance is neither ready nor in a role
// from here on, and the servers hear of it when it was. Its phase stays,
// for the next agent to start it again. A probe that passes after this
// changes nothing.
func (r *runner) leave() {
	r.mu.Lock()
	r.leaving = true
	tell := r.status.Ready || len(r.status.Roles) > 0
	r.mu.Unlock()
	if tell {
		r.set(func(s *spec.InstanceStatus) { s.Message = "its node's agent is stopping" })
	}
}

// renew stops the runs for another runner to start the same instance from
// the template it has now. The servers aren't told it stopped: it's wanted
// running, and to them it only started again.
func (r *runner) renew() {
	r.mu.Lock()
	r.again = true
	r.mu.Unlock()
	r.stop("its template changed")
}

func (r *runner) renewing() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.again
}

func (r *runner) isStopped() bool {
	select {
	case <-r.stopped:
		return true
	default:
		return false
	}
}

// refresh renders the files again (a secret or config changed).
func (r *runner) refresh() {
	select {
	case r.reload <- struct{}{}:
	default:
	}
}

func (r *runner) set(f func(*spec.InstanceStatus)) {
	r.mu.Lock()
	f(&r.status)
	if r.leaving || r.transfer && r.status.Tasks["main"].State != "running" {
		r.status.Ready, r.status.Roles, r.status.ReadySince = false, nil, time.Time{}
	}
	st := r.status
	st.Tasks = maps.Clone(r.status.Tasks)
	r.mu.Unlock()
	r.a.report(r.name, r.uid, st)
}

func (r *runner) setTask(name string, f func(*spec.TaskStatus)) {
	r.set(func(s *spec.InstanceStatus) {
		if s.Tasks == nil {
			s.Tasks = map[string]spec.TaskStatus{}
		}
		ts := s.Tasks[name]
		f(&ts)
		s.Tasks[name] = ts
	})
}

func (r *runner) instance() *spec.Instance {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.in
}

func (r *runner) run(ctx context.Context) {
	defer close(r.done)
	defer func() {
		for key := range r.images {
			r.a.letGoImage(key)
		}
	}()
	in := r.instance()
	t := &in.Spec.Template
	if main := r.tasks["main"]; main != nil {
		// The previous image handed us a live task. Don't prepare its
		// directory, clear readiness or start a second copy.
		defer main.log.Close()
		defer r.cg.close()
		r.supervise(ctx, in)
		return
	}
	if in.Spec.Tenant != "" && (!t.Sandboxed() || r.transfer || r.a.cg == nil || !r.a.cg.cpu || !r.a.cg.memory) {
		r.finish(spec.PhaseFailed, -1, "tenant requires sandbox profile and CPU and memory cgroups")
		return
	}
	if b, _ := os.ReadFile(filepath.Join(r.dir, ".uid")); strings.TrimSpace(string(b)) != strconv.FormatUint(r.uid, 10) {
		os.RemoveAll(r.dir) // another instance under the same name
	}
	if err := os.MkdirAll(r.dir, 0o711); err != nil {
		r.finish(spec.PhaseFailed, -1, err.Error())
		return
	}
	writeFresh(filepath.Join(r.dir, ".uid"), []byte(strconv.FormatUint(r.uid, 10)), 0o600)
	if err := ownDir(filepath.Join(r.dir, ".logs"), 0o700); err != nil {
		r.finish(spec.PhaseFailed, -1, err.Error())
		return
	}
	if in.Spec.Restart == spec.RestartNever {
		// A job's outputs, key=value lines: empty for each try.
		writeFresh(filepath.Join(r.dir, outputFile), nil, 0o644)
	}
	if t.Workspace != "" {
		if err := os.MkdirAll(r.workspace(t.Workspace), 0o711); err != nil {
			r.finish(spec.PhaseFailed, -1, err.Error())
			return
		}
	}
	r.set(func(s *spec.InstanceStatus) {
		if s.Phase == "" || s.Phase == spec.PhaseLost {
			s.Phase = spec.PhasePending
		}
		s.Message = ""
		// Nothing runs here yet. What the servers have is of the runs
		// before these, which an agent ends without a word when it
		// stops: ready, and in roles only a probe that had put them
		// there would take out again.
		s.Ready, s.Roles = false, nil
		if r.transfer {
			// A cold start has no inherited handle. Even a probe passing
			// on a reused port can't confirm a launch that hasn't happened.
			main := s.Tasks["main"]
			main.State = "waiting"
			s.Tasks = map[string]spec.TaskStatus{"main": main}
		}
	})

	// Get ready: runtimes, downloads, images and files, retrying while
	// it's still wanted.
	runs := []struct {
		name string
		run  *spec.Run
	}{{"main", &t.Run}}
	for i := range t.Sidecars {
		runs = append(runs, struct {
			name string
			run  *spec.Run
		}{t.Sidecars[i].Name, &t.Sidecars[i].Run})
	}
	for wait := time.Second; ; wait = min(wait*2, time.Minute) {
		err := r.prepare(ctx, in, runs)
		if err == nil {
			break
		}
		if in.Spec.Restart == spec.RestartNever && errors.Is(err, errPermanent) {
			r.finish(spec.PhaseFailed, -1, err.Error())
			return
		}
		r.set(func(s *spec.InstanceStatus) { s.Message = err.Error() })
		select {
		case <-ctx.Done():
			return
		case <-r.stopped:
			if !r.renewing() {
				r.finish(spec.PhaseStopped, 0, r.why)
			}
			return
		case <-time.After(wait):
		}
	}
	// Closed on every way out, the ones opened before one that failed too.
	defer func() {
		for _, tk := range r.tasks {
			tk.log.Close()
		}
	}()
	for _, x := range runs {
		rt := r.a.runtimeFor(x.run)
		var log *rotator
		var err error
		if r.transfer {
			log, err = handoffLog(r.dir, r.a.cfg.LogMax, nil)
		} else {
			log, err = newRotator(filepath.Join(r.dir, ".logs", x.name+".log"), r.a.cfg.LogMax)
		}
		if err != nil {
			r.finish(spec.PhaseFailed, -1, err.Error())
			return
		}
		// top reads the tasks under the lock while this fills them in;
		// from here on the map is only read.
		r.mu.Lock()
		r.tasks[x.name] = &task{name: x.name, run: x.run, rt: rt, log: log}
		r.mu.Unlock()
	}

	if c := r.a.cg; c != nil {
		cg, err := c.instance(r.name, limitsOf(t.Resources))
		if err != nil {
			if in.Spec.Tenant != "" {
				r.finish(spec.PhaseFailed, -1, "cannot enforce tenant limits")
				return
			}
			// Run all the same: better unlimited than down.
			r.a.cfg.Logf("%s: no cgroup, so no limits: %v", r.name, err)
		} else {
			r.cg = cg
			defer cg.close()
		}
	}

	r.set(func(s *spec.InstanceStatus) {
		s.Phase, s.Started, s.Message = spec.PhaseRunning, time.Now(), ""
		s.Ready = t.Ready == nil
		if s.Ready {
			s.ReadySince = time.Now()
		}
	})
	r.supervise(ctx, in)
}

func (r *runner) supervise(ctx context.Context, in *spec.Instance) {
	t := &in.Spec.Template
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	exits := make(chan exit, len(r.tasks))
	var wg sync.WaitGroup
	for _, tk := range r.tasks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.loop(runCtx, in, tk, exits)
		}()
	}
	if t.Ready != nil {
		go r.probe(runCtx, in, t.Ready, true)
	}
	if t.Alive != nil {
		go r.probe(runCtx, in, t.Alive, false)
	}
	for role, p := range t.Roles {
		go r.probeRole(runCtx, in, role, p)
	}
	var deadline <-chan time.Time
	if d := in.Spec.Deadline.D(); d > 0 {
		tm := time.NewTimer(d)
		defer tm.Stop()
		deadline = tm.C
	}

	phase, code, msg := "", 0, ""
	for phase == "" {
		select {
		case <-ctx.Done():
			if r.isStopped() && !r.drainUntil.IsZero() {
				phase, msg = spec.PhaseStopped, r.why
				break
			}
			// The agent is stopping: the runs end, the servers keep
			// them as running (not ready, see leave), and the next
			// agent starts them again.
			r.stopAll(in)
			cancel()
			wg.Wait()
			return
		case <-r.stopped:
			r.waitDrain(ctx, in)
			phase, msg = spec.PhaseStopped, r.why
		case <-deadline:
			phase, code, msg = spec.PhaseFailed, -1, "ran past its deadline of "+in.Spec.Deadline.D().String()
		case <-r.reload:
			if !r.isStopped() {
				r.rerender(in)
			}
		case e := <-exits:
			// Only a job's main run ends the instance.
			if in.Spec.Restart == spec.RestartNever && e.task == "main" {
				phase, code = spec.PhaseSucceeded, e.code
				if e.msg != "" {
					phase, msg = spec.PhaseFailed, e.msg
				} else if e.code != 0 {
					phase, msg = spec.PhaseFailed, fmt.Sprintf("exit %d", e.code)
				}
			}
		}
	}
	r.stopAll(in)
	cancel()
	wg.Wait()
	if phase == spec.PhaseStopped && r.renewing() {
		return
	}
	if phase == spec.PhaseSucceeded {
		out, err := readOutputs(filepath.Join(r.dir, outputFile))
		if err != nil {
			phase, msg = spec.PhaseFailed, err.Error()
		}
		r.set(func(s *spec.InstanceStatus) { s.Outputs = out })
	}
	r.finish(phase, code, msg)
}

// workspaceIn is where a container sees its run's workspace.
const workspaceIn = "/nothing/workspace"

// outputFile is a job's $NOTHING_OUTPUT, in its directory.
const outputFile = ".output"

// maxOutputs is what a job's outputs may take.
const maxOutputs = 32 << 10

// readOutputs reads key=value lines; blank lines and ones starting with #
// are skipped, and a later key wins. Over maxOutputs is an error: half of
// them is worse than none.
func readOutputs(p string) (spec.StringMap, error) {
	if _, err := os.Lstat(p); err != nil {
		return nil, nil
	}
	f, err := openFile(p)
	if err != nil {
		return nil, fmt.Errorf("outputs: $NOTHING_OUTPUT: %w", err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxOutputs+1))
	if err != nil {
		return nil, fmt.Errorf("outputs: %w", err)
	}
	if len(b) > maxOutputs {
		return nil, fmt.Errorf("outputs: more than %d KiB in $NOTHING_OUTPUT", maxOutputs>>10)
	}
	var out spec.StringMap
	for i, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSuffix(line, "\r")
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, fmt.Errorf("outputs: line %d isn't key=value", i+1)
		}
		if out == nil {
			out = spec.StringMap{}
		}
		out[k] = v
	}
	return out, nil
}

// workspace is the directory a workflow run's jobs on this node share.
func (r *runner) workspace(name string) string {
	return filepath.Join(r.a.cfg.DataDir, "workspaces", name)
}

type exit struct {
	task string
	code int
	msg  string
}

var errPermanent = errors.New("can't run")

func (r *runner) prepare(ctx context.Context, in *spec.Instance, runs []struct {
	name string
	run  *spec.Run
}) error {
	for _, x := range runs {
		if r.a.runtimeFor(x.run) == nil {
			return fmt.Errorf("%w: %s: this node has no %s runtime", errPermanent, x.name, x.run.RuntimeOf())
		}
		for _, f := range x.run.Fetch {
			if err := fetch(ctx, r.a.fetchHC, r.dir, f); err != nil {
				return err
			}
		}
		if x.run.Image != "" {
			rt := r.a.runtimeFor(x.run)
			key := imageKey(rt, x.run.Image)
			if !r.images[key] {
				// Held before the pull, so gc can't take it away between
				// the pull and the start.
				r.a.holdImage(key)
				r.images[key] = true
			}
			pctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
			pulled, err := rt.Pull(pctx, x.run.Image)
			cancel()
			if err != nil {
				return err
			}
			r.a.usedImage(key, pulled)
		}
	}
	for _, m := range in.Spec.Template.Volumes {
		if _, ok := r.a.cfg.Volumes[m.Volume]; !ok {
			return fmt.Errorf("%w: no volume %q on this node", errPermanent, m.Volume)
		}
	}
	_, err := r.render(in)
	return err
}

// render writes the template's files and returns the ones that changed.
func (r *runner) render(in *spec.Instance) ([]spec.File, error) {
	var changed []spec.File
	for _, f := range in.Spec.Template.Files {
		content, err := spec.Expand(f.Content, r.lookup(in, nil, nil))
		if err != nil {
			return nil, fmt.Errorf("file %s: %w", f.Path, err)
		}
		r.mu.Lock()
		old, had := r.files[f.Path]
		r.mu.Unlock()
		if had && old == content {
			continue
		}
		p, err := inside(r.dir, f.Path)
		if err != nil {
			return nil, err
		}
		mode := os.FileMode(0o644)
		if strings.HasPrefix(path.Clean(f.Path), "secrets/") {
			mode = 0o600
		}
		if f.Mode != "" {
			m, _ := strconv.ParseUint(f.Mode, 8, 32)
			mode = os.FileMode(m)
		}
		if err := noLinks(r.dir, p); err != nil {
			return nil, fmt.Errorf("file %w", err)
		}
		os.MkdirAll(filepath.Dir(p), 0o755)
		tmp := p + ".tmp"
		if err := writeFresh(tmp, []byte(content), mode); err != nil {
			return nil, err
		}
		os.Chmod(tmp, mode)
		// A changed file keeps the owner the run was given the directory as,
		// so one signalled to reread it still can.
		if uid, gid, ok := ownerOf(r.dir); ok && uid != os.Getuid() {
			os.Lchown(tmp, uid, gid)
		}
		if err := os.Rename(tmp, p); err != nil {
			return nil, err
		}
		r.mu.Lock()
		r.files[f.Path] = content
		r.mu.Unlock()
		if had {
			changed = append(changed, f)
		}
	}
	return changed, nil
}

func (r *runner) rerender(in *spec.Instance) {
	changed, err := r.render(in)
	if err != nil {
		r.set(func(s *spec.InstanceStatus) { s.Message = err.Error() })
		return
	}
	for _, f := range changed {
		switch f.OnChange {
		case "none":
		case "", "restart":
			for _, tk := range r.tasks {
				r.restart(tk, in, f.Path+" changed")
			}
		default:
			sig := parseSignal(f.OnChange)
			for _, tk := range r.tasks {
				if !r.isStopped() {
					tk.signal(sig)
				}
			}
		}
	}
	// A secret or config in a run's env or command line restarts that run.
	for _, tk := range r.tasks {
		l, err := r.launchFor(in, tk)
		if err != nil {
			continue
		}
		tk.mu.Lock()
		stale := tk.sig != "" && tk.sig != l.signature()
		tk.mu.Unlock()
		if stale {
			r.restart(tk, in, "its env or command changed")
		}
	}
}

// lookup resolves ${...} for one run (nil: for files, where ports are the
// main run's).
func (r *runner) lookup(in *spec.Instance, rt Runtime, record map[string]uint64) func(string) (string, bool) {
	if rt == nil {
		rt = r.a.runtimeFor(&in.Spec.Template.Run)
	}
	dirIn, hostNet := r.dir, true
	if rt != nil {
		dirIn, hostNet = rt.Inside(r.dir)
	}
	// A watch replaces both maps together, never mutating the old pair.
	// Use one pair for the entire launch, even across a concurrent rotation.
	var values map[string]map[string]string
	var versions map[string]uint64
	if record != nil {
		r.a.mu.Lock()
		values, versions = r.a.values, r.a.seenVer
		r.a.mu.Unlock()
	}
	return func(ref string) (string, bool) {
		if kind, name, key, ok := spec.SourceOf(ref); ok {
			if record != nil {
				src := kind + "/" + name
				v, found := values[src][key]
				if found && kind == spec.KindSecret && len(record) <= maxLaunchSecrets {
					record[name] = versions[src]
				}
				return v, found
			}
			return r.a.value(kind, name, key)
		}
		switch ref {
		case "node.ip":
			return r.a.cfg.IP, true
		case "node.name":
			return r.a.cfg.Name, true
		case "instance.name":
			return in.Name, true
		case "instance.owner":
			return in.Owner, true
		case "instance.ordinal":
			if in.Spec.Ordinal == nil {
				return "", true
			}
			return strconv.Itoa(*in.Spec.Ordinal), true
		case "dir":
			return dirIn, true
		case "workspace":
			if in.Spec.Template.Workspace == "" {
				return "", false
			}
			if rt == nil || rt.Name() == spec.RuntimeExec {
				return r.workspace(in.Spec.Template.Workspace), true
			}
			return workspaceIn, true
		}
		if k, ok := strings.CutPrefix(ref, "node.label."); ok {
			v, ok := r.a.cfg.Labels[k]
			return v, ok
		}
		if name, ok := strings.CutPrefix(ref, "port."); ok {
			p, ok := listenPort(in, name, hostNet)
			return strconv.Itoa(p), ok
		}
		if name, ok := strings.CutPrefix(ref, "hostport."); ok {
			p, ok := in.Spec.Ports[name]
			return strconv.Itoa(p), ok
		}
		return "", false
	}
}

// listenPort is the port a run listens on: the host port on the node's
// network, To (or the host port) in a container with its own.
func listenPort(in *spec.Instance, name string, hostNet bool) (int, bool) {
	p, ok := in.Spec.Ports[name]
	if !ok || hostNet {
		return p, ok
	}
	for _, tp := range in.Spec.Template.Ports {
		if tp.Name == name && tp.To > 0 {
			return tp.To, true
		}
	}
	return p, true
}

// Bound the extra status even with many sidecars sharing a large env.
const maxLaunchSecrets = 16
const maxReportingTasks = 16

// launchFor builds what the runtime needs for one start of tk.
func (r *runner) launchFor(in *spec.Instance, tk *task) (*launch, error) {
	t := &in.Spec.Template
	var record map[string]uint64
	if r.a.cfg.ReportSecretVersions && len(t.Sidecars) < maxReportingTasks {
		record = make(map[string]uint64)
	}
	lookup := r.lookup(in, tk.rt, record)
	dirIn, hostNet := tk.rt.Inside(r.dir)
	env := map[string]string{
		"NOTHING_INSTANCE": in.Name, "NOTHING_OWNER": in.Owner, "NOTHING_NODE": r.a.cfg.Name,
		"NOTHING_IP": r.a.cfg.IP, "NOTHING_DIR": dirIn, "NOTHING_RUN": tk.name,
	}
	if in.Spec.Tenant != "" {
		delete(env, "NOTHING_DIR")
	} else if in.Spec.Restart == spec.RestartNever {
		env["NOTHING_OUTPUT"] = path.Join(dirIn, outputFile)
		if dirIn == r.dir {
			env["NOTHING_OUTPUT"] = filepath.Join(r.dir, outputFile)
		}
	}
	if w := t.Workspace; w != "" {
		env["NOTHING_WORKSPACE"] = r.workspace(w)
		if tk.rt.Name() != spec.RuntimeExec {
			env["NOTHING_WORKSPACE"] = workspaceIn
		}
	}
	if in.Spec.Ordinal != nil {
		env["NOTHING_ORDINAL"] = strconv.Itoa(*in.Spec.Ordinal)
	}
	for name, hp := range in.Spec.Ports {
		p, _ := listenPort(in, name, hostNet)
		up := envName(name)
		env["PORT_"+up] = strconv.Itoa(p)
		env["HOST_PORT_"+up] = strconv.Itoa(hp)
	}
	for _, src := range []spec.StringMap{t.Env, tk.run.Env} {
		for k, v := range src {
			x, err := spec.Expand(v, lookup)
			if err != nil {
				return nil, fmt.Errorf("env %s: %w", k, err)
			}
			env[k] = x
		}
	}
	execLine, err := spec.Expand(tk.run.Exec, lookup)
	if err != nil {
		return nil, fmt.Errorf("exec: %w", err)
	}
	args, err := spec.SplitCommand(execLine)
	if err != nil {
		return nil, err
	}
	for _, a := range tk.run.Args {
		x, err := spec.Expand(a, lookup)
		if err != nil {
			return nil, fmt.Errorf("args: %w", err)
		}
		args = append(args, x)
	}
	l := &launch{ID: "nothing-" + in.Name + "-" + tk.name, Args: args, Image: tk.run.Image, Exec: tk.run.Exec != "", Env: env, Dir: r.dir,
		Workdir: tk.run.Dir, User: tk.run.User, Stdout: tk.log, Stderr: tk.log, Cgroup: r.cg}
	l.isolated = in.Spec.Tenant != ""
	l.transfer = r.transfer
	if l.transfer {
		l.handoff = r.a.cfg.Handoff
	}
	if len(record) > 0 && len(record) <= maxLaunchSecrets {
		l.secretVersions = record
	}
	l.CPU, l.Memory = t.Resources.Caps()
	if t.Workspace != "" {
		l.Workspace = r.workspace(t.Workspace)
	}
	if tk.rt.Name() != spec.RuntimeExec && !l.isolated {
		l.Mounts = append(l.Mounts, mount{Host: r.dir, Path: dirIn})
		if t.Workspace != "" {
			l.Mounts = append(l.Mounts, mount{Host: r.workspace(t.Workspace), Path: workspaceIn})
		}
	}
	for _, m := range t.Volumes {
		l.Mounts = append(l.Mounts, mount{Host: r.a.cfg.Volumes[m.Volume], Path: m.Path, ReadOnly: m.ReadOnly})
	}
	if !hostNet {
		for name, hp := range in.Spec.Ports {
			to, _ := listenPort(in, name, false)
			l.Ports = append(l.Ports, portMap{Host: hp, To: to})
		}
	}
	return l, nil
}

func envName(s string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r - 'a' + 'A'
		case r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		}
		return '_'
	}, s)
}

// loop starts tk and starts it again as the restart policy says, until
// runCtx ends.
func (r *runner) loop(ctx context.Context, in *spec.Instance, tk *task, exits chan<- exit) {
	backoff := time.Second
	for ctx.Err() == nil && !r.isStopped() {
		tk.mu.Lock()
		h := tk.h // non-nil on the first iteration after handoff
		tk.mu.Unlock()
		ooms := r.cg.ooms()
		started := in.Status.Tasks[tk.name].Started
		if h == nil {
			l, err := r.launchFor(in, tk)
			if err == nil {
				tk.mu.Lock()
				tk.sig = l.signature()
				tk.mu.Unlock()
				if !l.transfer {
					tk.rt.Cleanup(l.ID, r.dir)
				}
				if r.isStopped() {
					return
				}
				h, err = tk.rt.Start(l)
			}
			if err != nil {
				r.setTask(tk.name, func(ts *spec.TaskStatus) {
					ts.State, ts.Message = "waiting", err.Error()
					ts.SecretVersions = nil
				})
				r.set(func(s *spec.InstanceStatus) { s.Message = tk.name + ": " + err.Error() })
				if in.Spec.Restart == spec.RestartNever && tk.name == "main" {
					exits <- exit{tk.name, -1, err.Error()}
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				backoff = min(backoff*2, time.Minute)
				continue
			}
			started = time.Now()
			tk.mu.Lock()
			if tk.ended {
				// stopAll came while this was starting and found no run to
				// end: this one would outlive the instance.
				tk.mu.Unlock()
				sig, timeout := stopPolicy(in)
				r.end(tk.name, h, sig, timeout)
				return
			}
			tk.h, tk.started, tk.restarting = h, started, false
			tk.mu.Unlock()
			r.setTask(tk.name, func(ts *spec.TaskStatus) {
				ts.State, ts.Started, ts.Message = "running", started, ""
				ts.SecretVersions = l.secretVersions
			})
			// Started at last: its earlier failure to start is no longer news
			// (a ready instance kept "main: fork/exec ...: no such file" once
			// the binary was back).
			r.set(func(s *spec.InstanceStatus) {
				if r.transfer && in.Spec.Template.Ready == nil {
					s.Ready, s.ReadySince = true, started
				}
				if strings.HasPrefix(s.Message, tk.name+": ") {
					s.Message = ""
				}
			})
		}
		select {
		case <-h.exited:
		case <-ctx.Done():
			return // stopAll ends it
		}
		tk.mu.Lock()
		restarting, ended, why, probe := tk.restarting, tk.ended, tk.why, tk.probeRestart
		tk.h = nil
		tk.mu.Unlock()
		code := h.code
		// The kernel killed it, or one of its processes, for memory. The
		// count is the instance's: a sidecar's kill at the same time is
		// put down to this run too.
		oom := ""
		if r.cg.ooms() > ooms {
			oom = r.cg.oomMessage()
		}
		r.setTask(tk.name, func(ts *spec.TaskStatus) {
			ts.State, ts.ExitCode = "exited", code
			ts.SecretVersions = nil
			if oom != "" {
				ts.Message = oom
			}
		})
		// stopAll ended it: a stop, not a restart (counting it made every
		// rollout look like a crash loop).
		if ctx.Err() != nil || ended || r.isStopped() {
			return
		}
		if !restarting && in.Spec.Restart == spec.RestartNever {
			if tk.name == "main" {
				// One that got over losing a process still succeeds.
				msg := ""
				if oom != "" && code != 0 {
					msg = fmt.Sprintf("exit %d, %s", code, oom)
				}
				exits <- exit{tk.name, code, msg}
				return
			}
			// A job's sidecar that ends early is restarted.
		}
		if time.Since(started) > time.Minute {
			backoff = time.Second
		}
		r.setTask(tk.name, func(ts *spec.TaskStatus) { ts.Restarts++ })
		r.set(func(s *spec.InstanceStatus) {
			s.Restarts++
			switch {
			case restarting && probe:
				s.RestartCause = "liveness"
			case restarting:
				s.RestartCause = "inputsChanged"
			case oom != "":
				s.RestartCause = "oomObserved"
			default:
				s.RestartCause = "exit"
			}
			s.Message = fmt.Sprintf("%s exited %d", tk.name, code)
			if oom != "" {
				s.Message += ", " + oom
			}
			// One stopped on purpose didn't crash, whatever its exit code.
			if restarting {
				s.Message = tk.name + " restarted: " + why
			}
		})
		if restarting {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, time.Minute)
	}
}

// restart stops the current run, the way in's spec says to stop it, so
// loop starts it again. A run already on its way out is left to it: a
// second stop would only count its timeout twice.
func (r *runner) restart(tk *task, in *spec.Instance, why string) {
	r.restartLaunch(tk, in, why, time.Time{}, false)
}

func (r *runner) restartLaunch(tk *task, in *spec.Instance, why string, start time.Time, probe bool) {
	tk.mu.Lock()
	h := tk.h
	// A probe or render can finish after withdrawal. Check under the
	// same lock waitDrain takes to see whether a restart is underway.
	if h == nil || tk.restarting || r.isStopped() || !start.IsZero() && start != tk.started {
		tk.mu.Unlock()
		return
	}
	tk.restarting, tk.why = true, why
	tk.probeRestart = probe
	tk.mu.Unlock()
	sig, timeout := stopPolicy(in)
	go h.stop(sig, timeout)
}

// signal sends sig to the current run, if there is one.
func (tk *task) signal(sig syscall.Signal) {
	tk.mu.Lock()
	h := tk.h
	tk.mu.Unlock()
	if h != nil {
		h.signal(sig)
	}
}

// stopPolicy is the signal that stops in's runs and how long they get.
func stopPolicy(in *spec.Instance) (syscall.Signal, time.Duration) {
	sig, timeout := syscall.SIGTERM, 30*time.Second
	if s := in.Spec.Template.Stop; s != nil {
		if s.Signal != "" {
			sig = parseSignal(s.Signal)
		}
		if s.Timeout > 0 {
			timeout = s.Timeout.D()
		}
	}
	return sig, timeout
}

// end stops a run, and says so when it had to be killed. Such a run takes
// its whole stop timeout every time, and so does whatever waits for it:
// its service's update, its node's drain, the agent's own stop.
func (r *runner) end(run string, h *handle, sig syscall.Signal, timeout time.Duration) {
	if h.stop(sig, timeout) {
		r.a.cfg.Logf("%s: %s was still running %s after %s: killed", r.name, run, timeout, sigName(sig))
	}
}

// stopAll ends every run: sidecars after the main one. A run still
// starting is ended by its loop.
func (r *runner) stopAll(in *spec.Instance) {
	sig, timeout := stopPolicy(in)
	end := func(tk *task) {
		tk.mu.Lock()
		tk.ended = true
		h := tk.h
		tk.mu.Unlock()
		if h != nil {
			select {
			case <-h.exited:
			default:
				r.end(tk.name, h, sig, timeout)
			}
		}
	}
	if tk := r.tasks["main"]; tk != nil {
		end(tk)
	}
	var wg sync.WaitGroup
	for name, tk := range r.tasks {
		if name != "main" {
			wg.Add(1)
			go func() { defer wg.Done(); end(tk) }()
		}
	}
	wg.Wait()
}

func (r *runner) finish(phase string, code int, msg string) {
	r.set(func(s *spec.InstanceStatus) {
		s.Phase, s.ExitCode, s.Message, s.Ready, s.Finished, s.Roles = phase, code, msg, false, time.Now(), nil
	})
}

// probe checks p every p.Every; ready probes set Ready, alive probes
// restart the runs after p.Failures failures in a row.
func (r *runner) probe(ctx context.Context, in *spec.Instance, p *spec.Probe, ready bool) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(p.Grace.D()):
	}
	port := in.Spec.Ports[p.Port]
	fails, passes := 0, 0
	tick := time.NewTicker(max(p.Every.D(), 100*time.Millisecond))
	defer tick.Stop()
	var start time.Time
	for {
		if r.transfer {
			r.mu.Lock()
			main := r.status.Tasks["main"]
			r.mu.Unlock()
			if main.State != "running" {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					continue
				}
			}
			if start != main.Started {
				start, passes, fails = main.Started, 0, 0
			}
		}
		err := r.a.cfg.Check(ctx, p, r.a.cfg.IP, port)
		if ctx.Err() != nil || r.isStopped() {
			return
		}
		if err == nil {
			fails, passes = 0, passes+1
		} else {
			fails, passes = fails+1, 0
		}
		switch {
		case ready && err == nil && passes == 1:
			r.set(func(s *spec.InstanceStatus) {
				if r.transfer && start != s.Tasks["main"].Started {
					return
				}
				if !s.Ready {
					s.Ready, s.ReadySince = true, time.Now()
				}
				// The last failure no longer holds.
				if strings.HasPrefix(s.Message, "not ready: ") || strings.HasPrefix(s.Message, "not alive: ") {
					s.Message = ""
				}
			})
		case err != nil && fails == p.Failures:
			r.set(func(s *spec.InstanceStatus) {
				if r.transfer && start != s.Tasks["main"].Started {
					return
				}
				if ready {
					s.Ready, s.Message = false, "not ready: "+err.Error()
				} else {
					s.Message = "not alive: " + err.Error() + "; restarting"
				}
			})
			if ready {
				break
			}
			for _, tk := range r.tasks {
				r.restartLaunch(tk, in, "not alive: "+err.Error(), start, true)
			}
			fails = 0
			// Give it its grace again.
			select {
			case <-ctx.Done():
				return
			case <-time.After(p.Grace.D()):
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// probeRole puts role in the instance's Roles while p passes, taking it
// out after p.Failures failures in a row.
func (r *runner) probeRole(ctx context.Context, in *spec.Instance, role string, p *spec.Probe) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(p.Grace.D()):
	}
	port := in.Spec.Ports[p.Port]
	fails, has := 0, false
	tick := time.NewTicker(max(p.Every.D(), 100*time.Millisecond))
	defer tick.Stop()
	for {
		err := r.a.cfg.Check(ctx, p, r.a.cfg.IP, port)
		if ctx.Err() != nil || r.isStopped() {
			return
		}
		if err == nil {
			fails = 0
		} else {
			fails++
		}
		switch {
		case err == nil && !has:
			has = true
			r.set(func(s *spec.InstanceStatus) {
				if !slices.Contains(s.Roles, role) {
					s.Roles = append(slices.Clone(s.Roles), role)
					slices.Sort(s.Roles)
				}
			})
		case err != nil && has && fails >= p.Failures:
			has = false
			r.set(func(s *spec.InstanceStatus) {
				s.Roles = slices.DeleteFunc(slices.Clone(s.Roles), func(x string) bool { return x == role })
			})
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// check probes once: http passes on 2xx and 3xx, tcp when it connects.
func check(ctx context.Context, p *spec.Probe, ip string, port int) error {
	hc := checkHC
	ctx, cancel := context.WithTimeout(ctx, p.Timeout.D())
	defer cancel()
	addr := net.JoinHostPort(ip, strconv.Itoa(port))
	if p.TCP {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return err
		}
		return conn.Close()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+p.HTTP, nil)
	if err != nil {
		return err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 400 {
		return errors.New(resp.Status)
	}
	return nil
}
