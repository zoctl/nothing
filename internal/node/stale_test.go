package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/spec"
)

// A runner keeps the template it started with. An instance whose template
// changed under the same UID (the agent first saw it on a server that
// was behind) went on running the old one, for as long as it ran.
func TestTemplateChangeStartsAgain(t *testing.T) {
	f := newFakeAPI()
	a, _ := startAgent(t, f)
	yaml := func(what string) string {
		return "  run: {exec: \"sh -c 'echo " + what + "; while :; do sleep 0.05; done'\"}\n  stop: {timeout: 1s}\n  # service\n"
	}
	f.put(instance("db-0", yaml("one")))
	waitFor(t, "running", func() bool { return f.get("db-0").Phase == spec.PhaseRunning })
	waitFor(t, "one", func() bool { return strings.Contains(readLog(t, a, "db-0", "main"), "one") })

	next, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](instance("db-0", yaml("two")))
	next.Spec.Generation = 2
	f.put(next.Object())
	waitFor(t, "the new template to run", func() bool { return strings.Contains(readLog(t, a, "db-0", "main"), "two") })
	waitFor(t, "running", func() bool { return f.get("db-0").Phase == spec.PhaseRunning })
	f.mu.Lock()
	phases := slices.Clone(f.phases["db-0"])
	f.mu.Unlock()
	for _, p := range phases {
		if p != spec.PhasePending && p != spec.PhaseRunning {
			t.Fatalf("the servers were told %v: it's wanted running, and a stop would have its service start it once more", phases)
		}
	}

	// The same generation again changes nothing.
	log := readLog(t, a, "db-0", "main")
	f.put(next.Object())
	time.Sleep(300 * time.Millisecond)
	if now := readLog(t, a, "db-0", "main"); now != log {
		t.Fatalf("started again with nothing changed: %q", now)
	}
}

// An agent that stops goes on with its heartbeats while its runs stop: a
// run can take its whole stop timeout, and a node silent for that long
// was called down, with everything on it replaced elsewhere.
func TestHeartbeatsWhileStopping(t *testing.T) {
	f := newFakeAPI()
	a := New(Config{Name: "n1", IP: "127.0.0.1", DataDir: t.TempDir(), Runtimes: []Runtime{ExecRuntime()},
		Zone: dns.New("", 0), HeartbeatEvery: 20 * time.Millisecond,
		API:   &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{f}}},
		Check: func(context.Context, *spec.Probe, string, int) error { return nil },
		Logf:  t.Logf})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	// Takes most of a second to stop.
	f.put(instance("slow-1", "  run: {exec: \"sh -c 'trap \\\"sleep 0.8; exit 0\\\" TERM; echo up; while :; do sleep 0.05; done'\"}\n  stop: {timeout: 5s}\n  # service\n"))
	waitFor(t, "running", func() bool { return f.get("slow-1").Phase == spec.PhaseRunning })
	waitFor(t, "up", func() bool { return strings.Contains(readLog(t, a, "slow-1", "main"), "up") })
	beats := func() int { f.mu.Lock(); defer f.mu.Unlock(); return f.beats }
	cancel()
	before, start := beats(), time.Now()
	<-done
	took, got := time.Since(start), beats()-before
	if took < 500*time.Millisecond {
		t.Fatalf("the run stopped in %s: nothing to tell from", took)
	}
	if got < 5 {
		t.Fatalf("%d heartbeats in the %s its run took to stop", got, took)
	}
	after := beats()
	time.Sleep(100 * time.Millisecond)
	if now := beats(); now != after {
		t.Fatalf("%d heartbeats after Run returned", now-after)
	}
	if st := f.get("slow-1"); st.Phase != spec.PhaseRunning {
		t.Fatalf("the servers were told %+v: an agent's stop leaves its instances as running", st)
	}
}

// A run that ignores its stop signal takes its whole timeout, every time
// it's stopped, and the agent's own stop waits for it: the agent's log
// names it.
func TestKilledRunIsNamed(t *testing.T) {
	f := newFakeAPI()
	var (
		mu    sync.Mutex
		lines []string
	)
	a := New(Config{Name: "n1", IP: "127.0.0.1", DataDir: t.TempDir(), Runtimes: []Runtime{ExecRuntime()},
		Zone: dns.New("", 0), HeartbeatEvery: 50 * time.Millisecond,
		API:   &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{f}}},
		Check: func(context.Context, *spec.Probe, string, int) error { return nil },
		Logf: func(format string, args ...any) {
			mu.Lock()
			lines = append(lines, fmt.Sprintf(format, args...))
			mu.Unlock()
		}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	f.put(instance("deaf-1", "  run: {exec: \"sh -c 'trap \\\"\\\" TERM; echo up; while :; do sleep 0.05; done'\"}\n  stop: {timeout: 300ms}\n  # service\n"))
	f.put(instance("fine-1", "  run: {exec: \"sh -c 'echo up; while :; do sleep 0.05; done'\"}\n  stop: {timeout: 5s}\n  # service\n"))
	for _, n := range []string{"deaf-1", "fine-1"} {
		waitFor(t, n+" up", func() bool { return strings.Contains(readLog(t, a, n, "main"), "up") })
	}
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	var killed []string
	for _, l := range lines {
		if strings.Contains(l, "killed") {
			killed = append(killed, l)
		}
	}
	if len(killed) != 1 || !strings.Contains(killed[0], "deaf-1: main") || !strings.Contains(killed[0], "300ms after SIGTERM") {
		t.Fatalf("killed runs named: %q, want deaf-1's main alone, with its timeout and signal", killed)
	}
}

// twoServers starts an agent on two servers, the second some writes behind
// the first, as one with a slow disk is. down, once set, has the first
// answer 503; asked counts the watches the second took.
func twoServers(t *testing.T, staleFor time.Duration) (ahead *fakeAPI, a *Agent, down, asked *atomic.Int64) {
	ahead = newFakeAPI()
	behind := newFakeAPI()
	behind.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: []byte(`{"data":{}}`)})
	for range 5 {
		ahead.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: []byte(`{"data":{}}`)})
	}
	down, asked = new(atomic.Int64), new(atomic.Int64)
	srv := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Host == "behind":
			if r.URL.Path == "/v1/watch" {
				asked.Add(1)
			}
			behind.ServeHTTP(w, r)
		case down.Load() != 0:
			http.Error(w, `{"error":"no leader yet"}`, http.StatusServiceUnavailable)
		default:
			ahead.ServeHTTP(w, r)
		}
	})
	a = New(Config{Name: "n1", IP: "127.0.0.1", DataDir: t.TempDir(), Runtimes: []Runtime{ExecRuntime()},
		Zone: dns.New("", 0), HeartbeatEvery: 50 * time.Millisecond, StaleFor: staleFor,
		API:   &api.Client{Addrs: []string{"http://ahead", "http://behind"}, HTTP: &http.Client{Transport: handlerTransport{srv}}},
		Check: func(context.Context, *spec.Probe, string, int) error { return nil },
		Logf:  t.Logf})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return ahead, a, down, asked
}

const forever = "  run: {exec: \"sh -c 'echo $$ > pid; while :; do sleep 0.05; done'\"}\n  stop: {timeout: 1s}\n  # service\n"

// With the first server gone the agent asks the second, whose answer is
// older than what the agent has: taken, it stopped the instances made
// since and started the ones stopped since. It's left aside.
func TestWatchLeavesServerBehind(t *testing.T) {
	ahead, a, down, asked := twoServers(t, time.Hour)
	ahead.put(instance("db-0", forever))
	waitFor(t, "running", func() bool { return ahead.get("db-0").Phase == spec.PhaseRunning })
	pidFile := filepath.Join(a.cfg.DataDir, "instances", "db-0", "pid")
	waitFor(t, "its pid", func() bool { b, _ := os.ReadFile(pidFile); return len(b) > 0 })
	pid, _ := os.ReadFile(pidFile)

	down.Store(1)
	// The watch under way is still the first server's: a write ends it.
	ahead.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "other"}, Spec: []byte(`{"data":{}}`)})
	waitFor(t, "the server behind to be asked a few times", func() bool { return asked.Load() >= 3 })
	if now, err := os.ReadFile(pidFile); err != nil || string(now) != string(pid) {
		t.Fatalf("a server behind had the instance stopped: pid %q (%v), was %q", now, err, pid)
	}
	down.Store(0)
	ahead.mu.Lock()
	stop, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](ahead.objects["Instance/db-0"])
	ahead.mu.Unlock()
	stop.Spec.Desired = spec.DesiredStop
	ahead.put(stop.Object())
	waitFor(t, "the first server to be followed again", func() bool { return ahead.get("db-0").Phase == spec.PhaseStopped })
}

// Nothing newer for StaleFor: the servers are what there is, a cluster
// set up again or brought back from a backup.
func TestWatchTakesServersBehindInTheEnd(t *testing.T) {
	ahead, a, down, _ := twoServers(t, 200*time.Millisecond)
	ahead.put(instance("db-0", forever))
	dir := filepath.Join(a.cfg.DataDir, "instances", "db-0")
	waitFor(t, "its pid", func() bool { b, _ := os.ReadFile(filepath.Join(dir, "pid")); return len(b) > 0 })
	down.Store(1)
	ahead.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "other"}, Spec: []byte(`{"data":{}}`)})
	waitFor(t, "the instance the servers no longer have to go", func() bool {
		_, err := os.Stat(dir)
		return os.IsNotExist(err)
	})
}

// stopsOnTerm is a run that says at once when it was told to stop, and
// takes a while to.
const stopsOnTerm = "  run: {exec: \"sh -c 'trap \\\"echo term; sleep 0.3; exit 0\\\" TERM; echo up; while :; do sleep 0.05 & wait $!; done'\"}\n" +
	"  ports: [api]\n  stop: {timeout: 5s}\n  # service\n"

// An agent that stops says first that nothing it runs is ready or in a
// role, and signals the runs after: for as long as a restart took, the
// names and the ingress sent callers to runs that were stopping or not
// there, and a database's primary kept its name while it was down.
func TestStoppingAgentSaysNotReady(t *testing.T) {
	f := newFakeAPI()
	a := New(Config{Name: "n1", IP: "127.0.0.1", DataDir: t.TempDir(), Runtimes: []Runtime{ExecRuntime()},
		Zone: dns.New("", 0), HeartbeatEvery: 20 * time.Millisecond,
		API:   &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{f}}},
		Check: func(context.Context, *spec.Probe, string, int) error { return nil },
		Logf:  t.Logf})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()

	in := instance("pg-0", stopsOnTerm)
	in.Owner = "Service/pg"
	var s spec.InstanceSpec
	json.Unmarshal(in.Spec, &s)
	s.Template.Roles = map[string]*spec.Probe{"primary": {HTTP: "/primary", Port: "api", Every: spec.Duration(50 * time.Millisecond), Failures: 2}}
	in.Spec, _ = json.Marshal(s)
	f.put(in)
	waitFor(t, "ready and the primary", func() bool {
		st := f.get("pg-0")
		return st.Phase == spec.PhaseRunning && st.Ready && slices.Equal(st.Roles, []string{"primary"})
	})
	waitFor(t, "up", func() bool { return strings.Contains(readLog(t, a, "pg-0", "main"), "up") })

	// Whether the run had its signal when the servers heard, which they
	// take a while to: a run signalled as the agent was has said so by
	// then.
	var signalled []bool
	f.mu.Lock()
	f.onStatus = func(u StatusUpdate) {
		if u.Name == "pg-0" && !u.Status.Ready && len(u.Status.Roles) == 0 {
			time.Sleep(200 * time.Millisecond)
			signalled = append(signalled, strings.Contains(readLog(t, a, "pg-0", "main"), "term"))
		}
	}
	f.mu.Unlock()
	cancel()
	<-done
	f.mu.Lock()
	got := slices.Clone(signalled)
	f.mu.Unlock()
	if len(got) == 0 {
		t.Fatalf("the agent stopped with the servers holding %+v: never told it isn't ready", f.get("pg-0"))
	}
	if got[0] {
		t.Fatal("the run had its signal before the servers heard it isn't ready")
	}
	if log := readLog(t, a, "pg-0", "main"); !strings.Contains(log, "term") {
		t.Fatalf("the run was never stopped: %q", log)
	}
	st := f.get("pg-0")
	if st.Phase != spec.PhaseRunning {
		t.Fatalf("left as %q: the next agent starts what's running", st.Phase)
	}
	if st.Ready || len(st.Roles) != 0 {
		t.Fatalf("left ready %v in the roles %v", st.Ready, st.Roles)
	}
}

// hangs is servers that take a call and never answer, once down.
type hangs struct {
	h    http.Handler
	down atomic.Bool
}

func (t *hangs) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.down.Load() {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return handlerTransport{t.h}.RoundTrip(r)
}

// With no server to tell, a stopping agent gives up after LeaveWithin and
// stops its runs all the same.
func TestStopsWithNoServerToTell(t *testing.T) {
	f := newFakeAPI()
	tr := &hangs{h: f}
	var logged atomic.Value
	logged.Store("")
	a := New(Config{Name: "n1", IP: "127.0.0.1", DataDir: t.TempDir(), Runtimes: []Runtime{ExecRuntime()},
		Zone: dns.New("", 0), HeartbeatEvery: 20 * time.Millisecond, LeaveWithin: 200 * time.Millisecond,
		API:   &api.Client{Addrs: []string{"http://one", "http://two"}, HTTP: &http.Client{Transport: tr}},
		Check: func(context.Context, *spec.Probe, string, int) error { return nil },
		Logf: func(format string, args ...any) {
			if strings.Contains(format, "servers not told") {
				logged.Store(format)
			}
			t.Logf(format, args...)
		}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { a.Run(ctx); close(done) }()
	f.put(instance("web-1", stopsOnTerm))
	waitFor(t, "ready", func() bool { return f.get("web-1").Ready })
	waitFor(t, "up", func() bool { return strings.Contains(readLog(t, a, "web-1", "main"), "up") })

	tr.down.Store(true)
	start := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the agent waits on servers that don't answer instead of stopping")
	}
	if took := time.Since(start); took < 200*time.Millisecond {
		t.Fatalf("stopped in %s: it didn't wait to tell the servers", took)
	}
	if log := readLog(t, a, "web-1", "main"); !strings.Contains(log, "term") {
		t.Fatalf("the run was never stopped: %q", log)
	}
	if logged.Load() == "" {
		t.Fatal("nothing logged about the servers not knowing")
	}
}

// Once the agent is stopping, a probe that passes doesn't make an instance
// ready again behind the report that it isn't.
func TestLeavingStaysNotReady(t *testing.T) {
	a := New(Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{ExecRuntime()}, Logf: t.Logf,
		API: &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{newFakeAPI()}}}})
	in := &spec.Instance{}
	in.Name, in.UID = "pg-0", 7
	in.Status = spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, Roles: []string{"primary"}}
	r := newRunner(a, in)
	a.runners[in.Name] = r
	r.leave()
	r.set(func(s *spec.InstanceStatus) { s.Ready, s.Roles = true, []string{"primary"} })
	// A report copied before leave, delayed until after the withdrawal.
	a.report(in.Name, in.UID, in.Status)
	a.mu.Lock()
	got, ok := a.dirty["pg-0"]
	a.mu.Unlock()
	if !ok || got.UID != 7 {
		t.Fatalf("nothing to report: %+v", got)
	}
	if got.Status.Ready || len(got.Status.Roles) != 0 || got.Status.Phase != spec.PhaseRunning {
		t.Fatalf("to report: %+v", got.Status)
	}

	// One that was neither has nothing to say.
	in2 := &spec.Instance{}
	in2.Name, in2.UID = "job-1", 8
	in2.Status = spec.InstanceStatus{Phase: spec.PhaseSucceeded}
	newRunner(a, in2).leave()
	a.mu.Lock()
	_, ok = a.dirty["job-1"]
	a.mu.Unlock()
	if ok {
		t.Fatal("an instance that wasn't ready is reported as it stops")
	}
}
