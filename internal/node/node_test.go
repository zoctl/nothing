package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/spec"
)

func TestHeartbeatVersions(t *testing.T) {
	a := &Agent{cfg: Config{Version: "v1"}}
	check := func(control, installed string) {
		t.Helper()
		s := a.heartbeat().Status
		if s.Version != control || s.SupervisorVersion != "v1" || s.InstalledVersion != installed {
			t.Fatalf("versions = %q, %q, %q; want %q, v1, %q", s.Version, s.SupervisorVersion, s.InstalledVersion, control, installed)
		}
	}
	check("v1", "")
	a.cfg.ControlVersion = filepath.Join(t.TempDir(), "version")
	a.cfg.InstalledVersion = func(control string) string {
		if control == "v2" {
			return "v2"
		}
		return ""
	}
	if err := os.WriteFile(a.cfg.ControlVersion, []byte("v2"), 0600); err != nil {
		t.Fatal(err)
	}
	check("v2", "v2")
	if err := os.Truncate(a.cfg.ControlVersion, 0); err != nil {
		t.Fatal(err)
	}
	check("supervisor-only", "")
}

// fakeAPI is the servers as an agent sees them.
type fakeAPI struct {
	mu      sync.Mutex
	index   uint64
	objects map[string]*spec.Object
	status  map[string]spec.InstanceStatus
	phases  map[string][]string // every phase an instance was reported in, in order
	beats   int
	changed chan struct{}
	// quiet, when set, is how long a watch with nothing new waits before
	// it says so; same counts those answers.
	quiet time.Duration
	same  int
	// onStatus, when set, gets each status as it's taken, the lock held.
	onStatus func(StatusUpdate)
}

func newFakeAPI() *fakeAPI {
	return &fakeAPI{objects: map[string]*spec.Object{}, status: map[string]spec.InstanceStatus{}, changed: make(chan struct{})}
}

func (f *fakeAPI) put(o *spec.Object) {
	f.mu.Lock()
	f.index++
	o.Version = f.index
	if old := f.objects[o.Ref()]; old != nil {
		o.UID = old.UID
	} else if o.UID == 0 {
		o.UID = f.index
	}
	f.objects[o.Ref()] = o
	close(f.changed)
	f.changed = make(chan struct{})
	f.mu.Unlock()
}

func (f *fakeAPI) del(ref string) {
	f.mu.Lock()
	f.index++
	delete(f.objects, ref)
	close(f.changed)
	f.changed = make(chan struct{})
	f.mu.Unlock()
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/v1/watch":
		var since uint64
		fmt.Sscan(r.URL.Query().Get("index"), &since)
		for {
			f.mu.Lock()
			idx, ch := f.index, f.changed
			f.mu.Unlock()
			if idx > since {
				break
			}
			if since > idx {
				// Asked from past what this server has: it waits to get
				// there, and answers with what it has when it doesn't.
				select {
				case <-ch:
					continue
				case <-time.After(30 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				break
			}
			if f.quiet > 0 && r.URL.Query().Get("unchanged") != "" {
				select {
				case <-ch:
					continue
				case <-time.After(f.quiet):
				case <-r.Context().Done():
					return
				}
				f.mu.Lock()
				f.same++
				f.mu.Unlock()
				json.NewEncoder(w).Encode(Watch{Index: since, Unchanged: true})
				return
			}
			select {
			case <-ch:
			case <-time.After(time.Second):
			case <-r.Context().Done():
				return
			}
		}
		f.mu.Lock()
		w2 := Watch{Index: f.index}
		for _, o := range f.objects {
			c := o.Clone()
			if c.Kind == spec.KindInstance {
				if st, ok := f.status[c.Name]; ok {
					c.Status, _ = json.Marshal(st)
				}
			}
			w2.Objects = append(w2.Objects, c)
		}
		f.mu.Unlock()
		json.NewEncoder(w).Encode(w2)
	case strings.HasSuffix(r.URL.Path, "/heartbeat"):
		f.mu.Lock()
		f.beats++
		f.mu.Unlock()
	case strings.HasSuffix(r.URL.Path, "/status"):
		var ups []StatusUpdate
		json.NewDecoder(r.Body).Decode(&ups)
		f.mu.Lock()
		for _, u := range ups {
			if o := f.objects[spec.KindInstance+"/"+u.Name]; o != nil && o.UID == u.UID {
				f.status[u.Name] = u.Status
				if f.onStatus != nil {
					f.onStatus(u)
				}
				if f.phases == nil {
					f.phases = map[string][]string{}
				}
				f.phases[u.Name] = append(f.phases[u.Name], u.Status.Phase)
				// As a server's write does: a new version, and a watch.
				f.index++
				c := *o
				c.Version = f.index
				f.objects[c.Ref()] = &c
				close(f.changed)
				f.changed = make(chan struct{})
			}
		}
		f.mu.Unlock()
	default:
		http.NotFound(w, r)
	}
}

func (f *fakeAPI) get(name string) spec.InstanceStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.status[name]
}

type handlerTransport struct{ h http.Handler }

func (t handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, r)
	return rec.Result(), nil
}

func startAgent(t *testing.T, f *fakeAPI, rts ...Runtime) (*Agent, string) {
	t.Helper()
	return startAgentWith(t, f, nil, rts...)
}

// startAgentWith is startAgent with the config changed by set first.
func startAgentWith(t *testing.T, f *fakeAPI, set func(*Config), rts ...Runtime) (*Agent, string) {
	t.Helper()
	dir := t.TempDir()
	vol := t.TempDir()
	if len(rts) == 0 {
		rts = []Runtime{ExecRuntime()}
	}
	cfg := Config{Name: "n1", IP: "127.0.0.1", Labels: map[string]string{"zone": "a"}, Volumes: map[string]string{"data": vol},
		DataDir: dir, Runtimes: rts, Zone: dns.New("", 0), HeartbeatEvery: 50 * time.Millisecond,
		API:   &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{f}}},
		Check: func(context.Context, *spec.Probe, string, int) error { return nil },
		Logf:  t.Logf}
	if set != nil {
		set(&cfg)
	}
	a := New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return a, vol
}

func instance(name, yaml string) *spec.Object {
	objs, err := spec.ParseYAML([]byte("kind: Job\nname: x\nspec:\n" + yaml))
	if err != nil {
		panic(err)
	}
	j, _ := spec.Decode[spec.JobSpec, spec.JobStatus](objs[0])
	restart := spec.RestartNever
	if strings.Contains(yaml, "# service") {
		restart = spec.RestartAlways
	}
	in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: name, Owner: "Job/x"},
		Spec: spec.InstanceSpec{Node: "n1", Generation: 1, Template: j.Spec.Template, Restart: restart, Desired: spec.DesiredRun,
			Ports: map[string]int{}}}
	for i, p := range j.Spec.Ports {
		in.Spec.Ports[p.Name] = 20000 + i
	}
	return in.Object()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func readLog(t *testing.T, a *Agent, name, run string) string {
	b, _ := os.ReadFile(filepath.Join(a.cfg.DataDir, "instances", name, ".logs", run+".log"))
	return string(b)
}

func TestJobRunsWithEnvFilesSecrets(t *testing.T) {
	f := newFakeAPI()
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindSecret, Name: "db"}, Spec: json.RawMessage(`{"data":{"password":"s3cret"}}`)})
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1"}, Spec: json.RawMessage(`{}`), Status: json.RawMessage(`{"ip":"10.0.0.1","ready":true}`)})
	a, vol := startAgent(t, f)
	os.WriteFile(filepath.Join(vol, "seed"), []byte("from the volume"), 0o644)
	f.put(instance("job-1", `
  run:
    exec: sh -c 'echo "port=$PORT_HTTP host=$HOST_PORT_HTTP node=${node.name} zone=${node.label.zone} a=$A"; cat conf/app.ini; cat srv/seed; ls -l secrets/pw | cut -c1-10; exit 0'
    env: {A: "${secret.db.password}x"}
  ports: [http]
  volumes: [{volume: data, path: /srv}]
  files:
    - {path: conf/app.ini, content: "pw=${secret.db.password} dir=${dir}"}
    - {path: secrets/pw, content: "${secret.db.password}"}
`))
	waitFor(t, "the job to finish", func() bool { return f.get("job-1").Phase == spec.PhaseSucceeded })
	got := readLog(t, a, "job-1", "main")
	dir := filepath.Join(a.cfg.DataDir, "instances", "job-1")
	for _, want := range []string{"port=20000 host=20000 node=n1 zone=a a=s3cretx", "pw=s3cret dir=" + dir, "from the volume", "-rw-------"} {
		if !strings.Contains(got, want) {
			t.Errorf("log lacks %q:\n%s", want, got)
		}
	}
	if st := f.get("job-1"); st.Tasks["main"].State != "exited" || st.Started.IsZero() || st.Finished.IsZero() {
		t.Errorf("status %+v", st)
	}
}

// A job's key=value lines in $NOTHING_OUTPUT come back as its outputs,
// and too many fail it. Two jobs of one run share its workspace, which
// goes when no instance names it.
func TestJobOutputsAndWorkspace(t *testing.T) {
	f := newFakeAPI()
	a, _ := startAgent(t, f)
	ws := func(o *spec.Object, w string) *spec.Object {
		in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		in.Spec.Template.Workspace = w
		return in.Object()
	}
	f.put(ws(instance("out-1", `  run: {exec: sh -c 'printf "tag=v1\n# no\n\nmsg=a=b\n" >> "$NOTHING_OUTPUT"; echo hi > "$NOTHING_WORKSPACE/f"'}
`), "r-1"))
	waitFor(t, "the job to finish", func() bool { st := f.get("out-1"); return st.Terminal() })
	if st := f.get("out-1"); st.Phase != spec.PhaseSucceeded || st.Outputs["tag"] != "v1" || st.Outputs["msg"] != "a=b" || len(st.Outputs) != 2 {
		t.Fatalf("%+v", st)
	}
	f.put(ws(instance("out-2", "  run: {exec: \"sh -c 'cat ${workspace}/f'\"}\n"), "r-1"))
	waitFor(t, "the second job", func() bool { st := f.get("out-2"); return st.Terminal() })
	if st := f.get("out-2"); st.Phase != spec.PhaseSucceeded || st.Outputs != nil || !strings.Contains(readLog(t, a, "out-2", "main"), "hi") {
		t.Fatalf("%+v %q", st, readLog(t, a, "out-2", "main"))
	}

	f.put(instance("big-1", `  run: {exec: sh big.sh}
  files: [{path: big.sh, content: 'i=0; while [ $i -lt 800 ]; do echo "k$i=0123456789012345678901234567890123456789"; i=$((i+1)); done >> "$NOTHING_OUTPUT"'}]
`))
	waitFor(t, "the big one", func() bool { st := f.get("big-1"); return st.Terminal() })
	if st := f.get("big-1"); st.Phase != spec.PhaseFailed || !strings.Contains(st.Message, "32 KiB") {
		t.Fatalf("%+v", st)
	}

	dir := filepath.Join(a.cfg.DataDir, "workspaces", "r-1")
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
	f.del(spec.KindInstance + "/out-1")
	f.del(spec.KindInstance + "/out-2")
	waitFor(t, "the workspace to go", func() bool { _, err := os.Stat(dir); return os.IsNotExist(err) })
}

func TestReadOutputs(t *testing.T) {
	p := filepath.Join(t.TempDir(), "o")
	os.WriteFile(p, []byte("a=1\r\nnot a pair\n"), 0o644)
	if _, err := readOutputs(p); err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Fatal(err)
	}
	if out, err := readOutputs(p + "x"); out != nil || err != nil {
		t.Fatal(out, err)
	}
}

func TestJobFailsAndMissingRef(t *testing.T) {
	f := newFakeAPI()
	startAgent(t, f)
	f.put(instance("bad-1", "  run: {exec: sh -c 'exit 3'}\n"))
	waitFor(t, "failure", func() bool { return f.get("bad-1").Phase == spec.PhaseFailed })
	if st := f.get("bad-1"); st.ExitCode != 3 || st.Message != "exit 3" {
		t.Errorf("status %+v", st)
	}
	f.put(instance("ref-1", "  run: {exec: 'echo ${secret.nope.x}'}\n"))
	waitFor(t, "failure", func() bool { return f.get("ref-1").Phase == spec.PhaseFailed })
	if st := f.get("ref-1"); !strings.Contains(st.Message, "secret.nope.x") {
		t.Errorf("status %+v", st)
	}
	f.put(instance("img-1", "  run: {image: example.com/x}\n"))
	waitFor(t, "failure", func() bool { return f.get("img-1").Phase == spec.PhaseFailed })
	if st := f.get("img-1"); !strings.Contains(st.Message, "no image runtime") {
		t.Errorf("status %+v", st)
	}
}

func TestServiceRestartsStopsAndReloads(t *testing.T) {
	f := newFakeAPI()
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: json.RawMessage(`{"data":{"level":"info"}}`)})
	a, _ := startAgent(t, f)
	// Exits after a moment; restarts; HUP prints and goes on.
	f.put(instance("svc-1", `
  run: {exec: "sh -c 'trap \"echo hup; cat level\" HUP; echo start; cat level; i=0; while [ $i -lt 600 ]; do sleep 0.05; i=$((i+1)); done'"}
  files: [{path: level, content: "${config.app.level}\n", onChange: SIGHUP}]
  stop: {timeout: 1s}
  # service
`))
	waitFor(t, "running", func() bool { return f.get("svc-1").Phase == spec.PhaseRunning })
	waitFor(t, "start", func() bool { return strings.Contains(readLog(t, a, "svc-1", "main"), "start\ninfo") })
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: json.RawMessage(`{"data":{"level":"debug"}}`)})
	waitFor(t, "the reload", func() bool { return strings.Contains(readLog(t, a, "svc-1", "main"), "hup\ndebug") })
	if f.get("svc-1").Restarts != 0 {
		t.Error("a signal restarted it")
	}
	// Stop.
	o := f.objects[spec.KindInstance+"/svc-1"].Clone()
	var s spec.InstanceSpec
	json.Unmarshal(o.Spec, &s)
	s.Desired, s.Reason = spec.DesiredStop, "scaled down"
	o.Spec, _ = json.Marshal(s)
	f.put(o)
	waitFor(t, "stopped", func() bool { return f.get("svc-1").Phase == spec.PhaseStopped })
	if st := f.get("svc-1"); st.Message != "scaled down" || st.Ready || st.Restarts != 0 || st.Tasks["main"].Restarts != 0 {
		t.Errorf("a stop counted as a restart: status %+v", st)
	}

	f.put(instance("crash-1", "  run: {exec: sh -c 'echo once; exit 1'}\n  # service\n"))
	waitFor(t, "a restart", func() bool { return f.get("crash-1").Restarts >= 1 })
	if st := f.get("crash-1"); st.Phase != spec.PhaseRunning || st.RestartCause != "exit" || !strings.Contains(st.Message, "main exited 1") {
		t.Errorf("status %+v", st)
	}
	// Deleted: the agent stops it and forgets it.
	f.del(spec.KindInstance + "/crash-1")
	waitFor(t, "the directory to go", func() bool {
		_, err := os.Stat(filepath.Join(a.cfg.DataDir, "instances", "crash-1"))
		return os.IsNotExist(err)
	})
}

// slowCleanup holds Cleanup until released, as three ctr calls on a busy
// node do.
type slowCleanup struct {
	Runtime
	entered chan struct{}
	release chan struct{}
}

func (s slowCleanup) Cleanup(id, dir string) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release
	s.Runtime.Cleanup(id, dir)
}

// A stop that comes while a run is being started, before the runner has
// its handle, still ends it: it once outlived its instance on a node and
// held the ports the next one was given.
func TestStopWhileStartingLeavesNothing(t *testing.T) {
	f := newFakeAPI()
	rt := slowCleanup{Runtime: ExecRuntime(), entered: make(chan struct{}, 1), release: make(chan struct{})}
	a, _ := startAgent(t, f, rt)
	f.put(instance("svc-1", "  run: {exec: \"sh -c 'echo $$ > pid; while :; do sleep 0.05; done'\"}\n  stop: {timeout: 1s}\n  # service\n"))
	select {
	case <-rt.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no start")
	}
	o := f.objects[spec.KindInstance+"/svc-1"].Clone()
	var s spec.InstanceSpec
	json.Unmarshal(o.Spec, &s)
	s.Desired, s.Reason = spec.DesiredStop, "replaced"
	o.Spec, _ = json.Marshal(s)
	f.put(o)
	time.Sleep(300 * time.Millisecond) // the runner sees the stop
	close(rt.release)
	waitFor(t, "stopped", func() bool { return f.get("svc-1").Phase == spec.PhaseStopped })
	time.Sleep(300 * time.Millisecond) // time for a stray run to write its pid
	b, err := os.ReadFile(filepath.Join(a.cfg.DataDir, "instances", "svc-1", "pid"))
	if err != nil {
		return // never started
	}
	var pid int
	fmt.Sscan(string(b), &pid)
	if pid > 0 && syscall.Kill(pid, 0) == nil {
		syscall.Kill(-pid, syscall.SIGKILL)
		t.Fatalf("the run (pid %d) outlived its stopped instance", pid)
	}
}

func TestDNSAndLogs(t *testing.T) {
	f := newFakeAPI()
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1"}, Spec: json.RawMessage(`{}`), Status: json.RawMessage(`{"ip":"10.0.0.1","ready":true}`)})
	a, _ := startAgent(t, f)
	in := instance("web-1", "  run: {exec: sh -c 'echo hello; sleep 30'}\n  ports: [http]\n  stop: {timeout: 1s}\n  # service\n")
	in.Owner = "Service/web"
	f.put(in)
	waitFor(t, "ready", func() bool { return f.get("web-1").Ready })
	f.put(f.objects[spec.KindInstance+"/web-1"].Clone()) // so the agent sees the status
	waitFor(t, "a DNS answer", func() bool {
		q := []byte{0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 3, 'w', 'e', 'b', 7, 'n', 'o', 't', 'h', 'i', 'n', 'g', 0, 0, 1, 0, 1}
		out := a.cfg.Zone.Handle(q, true)
		return len(out) > 12 && out[7] == 1
	})
	waitFor(t, "output", func() bool { return strings.Contains(readLog(t, a, "web-1", "main"), "hello") })
	req := httptest.NewRequest("GET", "/v1/agent/instances/web-1/logs?tail=100", nil)
	rec := httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Body.String() != "hello\n" {
		t.Errorf("logs %d %q", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest("GET", "/v1/agent/instances/..%2fx/logs", nil)
	rec = httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	if rec.Code == 200 {
		t.Error("path escape answered")
	}
}

func TestRoles(t *testing.T) {
	f := newFakeAPI()
	a, _ := startAgent(t, f)
	var primary atomic.Bool
	primary.Store(true)
	a.cfg.Check = func(_ context.Context, p *spec.Probe, _ string, _ int) error {
		if p.HTTP == "/primary" && !primary.Load() {
			return errors.New("503")
		}
		return nil
	}
	in := instance("pg-0", "  run: {exec: sleep 30}\n  ports: [api]\n  stop: {timeout: 1s}\n  # service\n")
	in.Owner = "Service/pg"
	var s spec.InstanceSpec
	json.Unmarshal(in.Spec, &s)
	s.Template.Roles = map[string]*spec.Probe{"primary": {HTTP: "/primary", Port: "api", Every: spec.Duration(50 * time.Millisecond), Failures: 2}}
	in.Spec, _ = json.Marshal(s)
	f.put(in)
	waitFor(t, "the primary role", func() bool { return slices.Equal(f.get("pg-0").Roles, []string{"primary"}) })
	primary.Store(false)
	waitFor(t, "the role to go", func() bool { st := f.get("pg-0"); return st.Phase == spec.PhaseRunning && len(st.Roles) == 0 })
}

// Runs that start hold no role yet. The servers still have the roles of
// the runs before them (an agent restart ends those and says nothing), and
// a role whose probe never passes again was never taken out: a database
// that came back as a replica stayed under its primary's name.
func TestRolesStartOver(t *testing.T) {
	f := newFakeAPI()
	a, _ := startAgent(t, f)
	a.cfg.Check = func(_ context.Context, p *spec.Probe, _ string, _ int) error {
		if p.HTTP == "/primary" {
			return errors.New("503")
		}
		return nil
	}
	in := instance("pg-0", "  run: {exec: sleep 30}\n  ports: [api]\n  stop: {timeout: 1s}\n  # service\n")
	in.Owner = "Service/pg"
	var s spec.InstanceSpec
	json.Unmarshal(in.Spec, &s)
	every := spec.Duration(50 * time.Millisecond)
	s.Template.Roles = map[string]*spec.Probe{
		"primary": {HTTP: "/primary", Port: "api", Every: every, Failures: 2},
		"replica": {HTTP: "/replica", Port: "api", Every: every, Failures: 2},
	}
	in.Spec, _ = json.Marshal(s)
	// As the agent before this one left it.
	in.Status, _ = json.Marshal(spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, Roles: []string{"primary"}})
	f.put(in)
	waitFor(t, "the replica role alone", func() bool {
		st := f.get("pg-0")
		return st.Phase == spec.PhaseRunning && slices.Equal(st.Roles, []string{"replica"})
	})

	// One that can't start yet is neither ready nor anything: names and
	// the ingress would send callers to runs that aren't there.
	waiting := instance("pg-1", "  run: {exec: sleep 30}\n  volumes: [{volume: nope, path: /data}]\n  # service\n")
	waiting.Owner = "Service/pg"
	waiting.Status = in.Status
	f.put(waiting)
	waitFor(t, "pg-1 to say what it waits for", func() bool { return strings.Contains(f.get("pg-1").Message, `no volume "nope"`) })
	if st := f.get("pg-1"); st.Ready || len(st.Roles) != 0 {
		t.Fatalf("waiting to start, and ready %v in the roles %v", st.Ready, st.Roles)
	}
}

// An instance that is ready again drops the message about its last failure.
func TestReadyAgainClearsMessage(t *testing.T) {
	f := newFakeAPI()
	a, _ := startAgent(t, f)
	var up atomic.Bool
	up.Store(true)
	a.cfg.Check = func(context.Context, *spec.Probe, string, int) error {
		if !up.Load() {
			return errors.New("connection refused")
		}
		return nil
	}
	in := instance("web-0", "  run: {exec: sleep 30}\n  ports: [http]\n  stop: {timeout: 1s}\n")
	in.Owner = "Service/web"
	var s spec.InstanceSpec
	json.Unmarshal(in.Spec, &s)
	s.Template.Ready = &spec.Probe{HTTP: "/", Port: "http", Every: spec.Duration(50 * time.Millisecond), Failures: 2}
	in.Spec, _ = json.Marshal(s)
	f.put(in)
	waitFor(t, "ready", func() bool { return f.get("web-0").Ready })
	up.Store(false)
	waitFor(t, "not ready", func() bool { st := f.get("web-0"); return !st.Ready && strings.HasPrefix(st.Message, "not ready: ") })
	up.Store(true)
	waitFor(t, "ready again without the message", func() bool { st := f.get("web-0"); return st.Ready && st.Message == "" })
}

// A task that couldn't start (its binary missing) and then does drops
// the message about it.
func TestStartedAgainClearsMessage(t *testing.T) {
	f := newFakeAPI()
	startAgent(t, f)
	bin := filepath.Join(t.TempDir(), "app")
	f.put(instance("app-0", "  # service\n  run: {exec: "+bin+"}\n  stop: {timeout: 1s}\n"))
	waitFor(t, "start error", func() bool { return strings.HasPrefix(f.get("app-0").Message, "main: ") })
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexec sleep 30\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "running without the message", func() bool {
		st := f.get("app-0")
		return st.Phase == spec.PhaseRunning && st.Message == ""
	})
}

// fakeCLI writes a script that records its arguments and, for run,
// prints and exits.
func fakeCLI(t *testing.T, name string) (path, argsFile string) {
	dir := t.TempDir()
	argsFile = filepath.Join(dir, "args")
	path = filepath.Join(dir, name)
	script := "#!/bin/sh\necho \"$*\" >> " + argsFile + "\nfor a in \"$@\"; do if [ \"$a\" = run ]; then echo from-container; exit 0; fi; done\nexit 0\n"
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return path, argsFile
}

func TestContainerRuntimes(t *testing.T) {
	ctr, ctrArgs := fakeCLI(t, "ctr")
	cli, cliArgs := fakeCLI(t, "container")
	hosts := filepath.Join(t.TempDir(), "hosts")
	os.WriteFile(hosts, nil, 0o644)
	old := hostNameFiles
	hostNameFiles = []string{hosts, filepath.Join(t.TempDir(), "missing")}
	t.Cleanup(func() { hostNameFiles = old })
	f := newFakeAPI()
	a, vol := startAgent(t, f, ExecRuntime(), Containerd(ctr, "k8s.io"), AppleContainer(cli))
	f.put(instance("c-1", `
  run: {image: nginx, runtime: containerd, exec: "nginx -p ${port.http}", user: "101"}
  ports: ["http:8080"]
  env: {PASSWORD: "x"}
  volumes: [{volume: data, path: /data, readOnly: true}]
`))
	f.put(instance("m-1", `
  run: {image: "registry.example.com/app:2", runtime: container, exec: "app -port ${port.http}"}
  ports: [{name: http, to: 80}]
  resources: {cpu: 250, memory: 64, limit: {cpu: 1500}}
`))
	waitFor(t, "c-1", func() bool { return f.get("c-1").Phase == spec.PhaseSucceeded })
	waitFor(t, "m-1", func() bool { return f.get("m-1").Phase == spec.PhaseSucceeded })
	b, _ := os.ReadFile(ctrArgs)
	dir := filepath.Join(a.cfg.DataDir, "instances", "c-1")
	for _, want := range []string{
		"-n k8s.io images ls -q name==docker.io/library/nginx:latest",
		"-n k8s.io images pull docker.io/library/nginx:latest",
		"-n k8s.io run --rm --net-host --env-file " + dir + "/.nothing-c-1-main.env --label nothing.id=nothing-c-1-main" +
			" --mount type=bind,src=" + hosts + ",dst=" + hosts + ",options=rbind:ro" +
			" --mount type=bind,src=" + dir + ",dst=/nothing,options=rbind:rw --mount type=bind,src=" + vol + ",dst=/data,options=rbind:ro" +
			" --user 101 docker.io/library/nginx:latest nothing-c-1-main nginx -p 20000",
		"-n k8s.io containers rm nothing-c-1-main",
	} {
		if !strings.Contains(string(b), want+"\n") {
			t.Errorf("ctr wasn't called with\n%s\ncalls:\n%s", want, b)
		}
	}
	env, _ := os.ReadFile(filepath.Join(dir, ".nothing-c-1-main.env"))
	if !strings.Contains(string(env), "PASSWORD=x\n") || !strings.Contains(string(env), "NOTHING_DIR=/nothing\n") {
		t.Errorf("env file %s", env)
	}
	if st, _ := os.Stat(filepath.Join(dir, ".nothing-c-1-main.env")); st.Mode().Perm() != 0o600 {
		t.Errorf("env file mode %v", st.Mode())
	}
	b, _ = os.ReadFile(cliArgs)
	mdir := filepath.Join(a.cfg.DataDir, "instances", "m-1")
	want := "run --rm --name nothing-m-1-main --env-file " + mdir + "/.nothing-m-1-main.env -l nothing.id=nothing-m-1-main -v " + mdir + ":/nothing -p 20000:80 --cpus 2 --memory 200M --entrypoint app registry.example.com/app:2 -port 80"
	if !strings.Contains(string(b), want+"\n") || !strings.Contains(string(b), "image inspect registry.example.com/app:2\n") {
		t.Errorf("container wasn't called with\n%s\ncalls:\n%s", want, b)
	}
	if got := readLog(t, a, "m-1", "main"); got != "from-container\n" {
		t.Errorf("log %q", got)
	}
}

// A containerd run with args and no exec hands them to the image's
// entrypoint, which ctr would otherwise drop: it's read from the content
// store, through the index to this machine's manifest and its config.
func TestContainerdArgsKeepEntrypoint(t *testing.T) {
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args")
	ctr := filepath.Join(dir, "ctr")
	script := `#!/bin/sh
echo "$*" >> ` + argsFile + `
case "$3 $4 $5" in
"images ls"*) printf 'REF TYPE DIGEST SIZE PLATFORMS LABELS\ndocker.io/library/registry:3 application/vnd.oci.image.index.v1+json sha256:idx 1 linux/` + runtime.GOARCH + ` -\n' ;;
"content get sha256:idx") echo '{"manifests":[{"digest":"sha256:other","platform":{"os":"linux","architecture":"s390x"}},{"digest":"sha256:man","platform":{"os":"linux","architecture":"` + runtime.GOARCH + `"}}]}' ;;
"content get sha256:man") echo '{"config":{"digest":"sha256:cfg"}}' ;;
"content get sha256:cfg") echo '{"config":{"Entrypoint":["/bin/registry"],"Cmd":["/etc/registry.yml"]}}' ;;
esac
exit 0
`
	if err := os.WriteFile(ctr, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	f := newFakeAPI()
	startAgent(t, f, ExecRuntime(), Containerd(ctr, "k8s.io"))
	f.put(instance("r-1", `
  run: {image: "registry:3", runtime: containerd, args: [serve, /etc/r.yml]}
`))
	waitFor(t, "r-1", func() bool { return f.get("r-1").Phase == spec.PhaseSucceeded })
	b, _ := os.ReadFile(argsFile)
	if !strings.Contains(string(b), " docker.io/library/registry:3 nothing-r-1-main /bin/registry serve /etc/r.yml\n") {
		t.Errorf("ctr run didn't keep the entrypoint:\n%s", b)
	}
}

// A root agent runs Apple's container as its user, through a wrapper, and
// a runtime that answers late joins the ones it offers.
func TestAppleContainerAsUser(t *testing.T) {
	cli, cliArgs := fakeCLI(t, "container")
	wrapArgs := filepath.Join(t.TempDir(), "wrap")
	wrap := filepath.Join(t.TempDir(), "wrap.sh")
	os.WriteFile(wrap, []byte("#!/bin/sh\necho \"$*\" >> "+wrapArgs+"\nshift 2\nexec \"$@\"\n"), 0o755)
	rt := appleContainer{cli: cli, as: &owner{uid: os.Getuid(), gid: os.Getgid(), name: "someone", wrap: []string{wrap, "as", "someone"}}}
	if err := rt.Probe(context.Background()); err != nil {
		t.Fatal(err)
	}
	f := newFakeAPI()
	a, _ := startAgent(t, f, ExecRuntime())
	if got := strings.Join(a.RuntimeNames(), ","); got != "exec" {
		t.Fatalf("runtimes %s", got)
	}
	a.AddRuntime(rt)
	a.AddRuntime(rt)
	if got := strings.Join(a.RuntimeNames(), ","); got != "exec,container" {
		t.Fatalf("runtimes after AddRuntime %s", got)
	}
	f.put(instance("m-1", `
  run: {image: "registry.example.com/app:2", runtime: container, exec: "app"}
`))
	waitFor(t, "m-1", func() bool { return f.get("m-1").Phase == spec.PhaseSucceeded })
	b, _ := os.ReadFile(wrapArgs)
	dir := filepath.Join(a.cfg.DataDir, "instances", "m-1")
	for _, want := range []string{
		"as someone " + cli + " system status",
		"as someone " + cli + " image inspect registry.example.com/app:2",
		"as someone " + cli + " run --rm --name nothing-m-1-main --env-file " + dir + "/.nothing-m-1-main.env",
		"as someone " + cli + " delete -f nothing-m-1-main",
	} {
		if !strings.Contains(string(b), want) {
			t.Errorf("wrapper wasn't called with\n%s\ncalls:\n%s", want, b)
		}
	}
	if c, _ := os.ReadFile(cliArgs); !strings.Contains(string(c), "run --rm --name nothing-m-1-main") {
		t.Errorf("the CLI didn't run: %s", c)
	}
	o := owner{uid: 501, name: "someone"}
	if got := strings.Join(o.prefix(), " "); got != "/bin/launchctl asuser 501 /usr/bin/sudo -n -H -u someone --" {
		t.Errorf("prefix %s", got)
	}
}

func TestNormalizeImage(t *testing.T) {
	for in, want := range map[string]string{
		"nginx":                         "docker.io/library/nginx:latest",
		"nginx:1.27":                    "docker.io/library/nginx:1.27",
		"grafana/grafana":               "docker.io/grafana/grafana:latest",
		"registry.example.com:5000/a/b": "registry.example.com:5000/a/b:latest",
		"localhost/x:1":                 "localhost/x:1",
		"ghcr.io/a/b@sha256:abc":        "ghcr.io/a/b@sha256:abc",
	} {
		if got := NormalizeImage(in); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
}

var _ = io.EOF

func TestNumericUser(t *testing.T) {
	for in, want := range map[string][3]int{"65534": {65534, 65534, 1}, "1000:100": {1000, 100, 1}, "nobody": {}, "1:x": {}, "": {}, "-1": {}} {
		uid, gid, ok := numericUser(in)
		if got := [3]int{uid, gid, map[bool]int{true: 1}[ok]}; got != want {
			t.Errorf("%q: %v, want %v", in, got, want)
		}
	}
}

func TestFetchAs(t *testing.T) {
	src := filepath.Join(t.TempDir(), "12345.json")
	os.WriteFile(src, []byte(`{"title":"x"}`), 0o644)
	dir := t.TempDir()
	for _, f := range []spec.Fetch{{URL: "file://" + src, To: "local/a"}, {URL: "file://" + src, To: "local/b", As: "node.json"}} {
		if err := fetch(context.Background(), http.DefaultClient, dir, f); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{"local/a/12345.json", "local/b/node.json"} {
		if b, err := os.ReadFile(filepath.Join(dir, p)); err != nil || string(b) != `{"title":"x"}` {
			t.Errorf("%s: %q, %v", p, b, err)
		}
	}
}

// A watch that answers "nothing new" leaves what runs running, and the
// next change still arrives.
func TestWatchUnchangedKeepsInstances(t *testing.T) {
	f := newFakeAPI()
	f.quiet = 20 * time.Millisecond
	a, _ := startAgent(t, f)
	in := instance("quiet-1", "  run: {exec: \"sh -c 'echo $$ > pid; while :; do sleep 0.05; done'\"}\n  stop: {timeout: 1s}\n  # service\n")
	f.put(in)
	waitFor(t, "running", func() bool { return f.get("quiet-1").Phase == spec.PhaseRunning })
	pidFile := filepath.Join(a.cfg.DataDir, "instances", "quiet-1", "pid")
	waitFor(t, "its pid", func() bool { b, _ := os.ReadFile(pidFile); return len(b) > 0 })
	pid, _ := os.ReadFile(pidFile)
	same := func() int { f.mu.Lock(); defer f.mu.Unlock(); return f.same }
	start := same()
	waitFor(t, "a few quiet watches", func() bool { return same() >= start+5 })
	if st := f.get("quiet-1"); st.Phase != spec.PhaseRunning || st.Restarts != 0 {
		t.Fatalf("after quiet watches: %+v", st)
	}
	if now, _ := os.ReadFile(pidFile); string(now) != string(pid) {
		t.Fatalf("started again: pid %s, was %s", now, pid)
	}
	stop, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](in)
	stop.Spec.Desired = spec.DesiredStop
	f.put(stop.Object())
	waitFor(t, "stopped", func() bool { return f.get("quiet-1").Phase == spec.PhaseStopped })
}

// A node that was silent for a while has its instances called lost; one
// that kept running says so again once the servers show it as lost.
func TestLostWhileRunningIsReportedAgain(t *testing.T) {
	f := newFakeAPI()
	startAgent(t, f)
	in := instance("db-0", "  run: {exec: \"sh -c 'while :; do sleep 0.05; done'\"}\n  stop: {timeout: 1s}\n  # service\n")
	f.put(in)
	waitFor(t, "running", func() bool { return f.get("db-0").Phase == spec.PhaseRunning })
	// The controllers, after missed heartbeats.
	f.mu.Lock()
	st := f.status["db-0"]
	st.Phase, st.Ready, st.Message = spec.PhaseLost, false, "node n1 is down"
	f.status["db-0"] = st
	f.index++
	c := *f.objects["Instance/db-0"]
	c.Version = f.index
	f.objects["Instance/db-0"] = &c
	close(f.changed)
	f.changed = make(chan struct{})
	f.mu.Unlock()
	waitFor(t, "running again", func() bool { st := f.get("db-0"); return st.Phase == spec.PhaseRunning && st.Message == "" })
}
