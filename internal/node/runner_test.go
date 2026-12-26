package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestSecretLaunchVersions(t *testing.T) {
	f := newFakeAPI()
	put := func(value string) uint64 {
		o := (&spec.Secret{Meta: spec.Meta{Kind: spec.KindSecret, Name: "db"}, Spec: spec.SecretSpec{Data: spec.StringMap{"privateKey": value}}}).Object()
		f.put(o)
		return o.Version
	}
	first := put("fixture-one")
	startAgentWith(t, f, func(c *Config) { c.ReportSecretVersions = true })
	f.put(instance("svc-1", `
  run: {exec: 'sleep 60', env: {A: '${secret.db.privateKey}'}}
  sidecars: [{name: helper, exec: 'sleep 60'}]
  files: [{path: conf, content: '${secret.db.privateKey}', onChange: none}]
  stop: {timeout: 1s}
  # service
`))
	check := func(version uint64) {
		t.Helper()
		waitFor(t, "running with the launch version", func() bool {
			s := f.get("svc-1")
			return s.Tasks["main"].SecretVersions["db"] == version && s.Tasks["helper"].State == "running"
		})
		s := f.get("svc-1")
		b, _ := json.Marshal(s.Tasks)
		if len(s.Tasks["main"].SecretVersions) != 1 || s.Tasks["helper"].SecretVersions != nil || strings.Contains(string(b), "privateKey") || strings.Contains(string(b), "fixture-") {
			t.Fatal("unexpected task metadata")
		}
	}
	check(first)
	check(put("fixture-two"))
	if st := f.get("svc-1"); st.Tasks["main"].Restarts == 0 || st.RestartCause != "inputsChanged" {
		t.Fatal("version changed without restart")
	}
}

func TestSecretLaunchSnapshot(t *testing.T) {
	in := &spec.Instance{}
	in.Spec.Template.Run = spec.Run{Exec: "true", Args: []string{"${secret.db.x}"}}
	in.Status.Tasks = map[string]spec.TaskStatus{"main": {SecretVersions: map[string]uint64{"db": 1}}}
	a := &Agent{values: map[string]map[string]string{"Secret/db": {"x": "one"}}, seenVer: map[string]uint64{"Secret/db": 1}}
	r := newRunner(a, in)
	if r.status.Tasks["main"].SecretVersions != nil || in.Status.Tasks["main"].SecretVersions["db"] != 1 {
		t.Fatal("reused or modified stored launch")
	}
	tk := &task{name: "main", run: &in.Spec.Template.Run, rt: ExecRuntime()}
	start := func() *launch {
		l, err := r.launchFor(in, tk)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	if start().secretVersions != nil {
		t.Fatal("reporting on by default")
	}
	a.cfg.ReportSecretVersions = true
	record := map[string]uint64{}
	lookup := r.lookup(in, tk.rt, record)
	l := start()
	a.values = map[string]map[string]string{"Secret/db": {"x": "one"}}
	a.seenVer = map[string]uint64{"Secret/db": 2}
	if next := start(); next.signature() != l.signature() || next.secretVersions["db"] != 2 || l.secretVersions["db"] != 1 {
		t.Fatal("version alone must not restart or relabel a task")
	}
	a.values = map[string]map[string]string{"Secret/db": {"x": "two"}}
	if v, ok := lookup("secret.db.x"); !ok || v != "one" || record["db"] != 1 {
		t.Fatal("mixed watch versions")
	}
	for i := range maxLaunchSecrets {
		n := fmt.Sprintf("s%d", i)
		a.values["Secret/"+n] = map[string]string{"x": "one"}
		a.seenVer["Secret/"+n] = 2
		tk.run.Args = append(tk.run.Args, "${secret."+n+".x}")
	}
	if start().secretVersions != nil {
		t.Fatal("partial version list")
	}
}

func TestSecretLaunchLateProbe(t *testing.T) {
	in := &spec.Instance{Meta: spec.Meta{Name: "web-1", UID: 5}}
	a := &Agent{cfg: Config{ReportSecretVersions: true}, dirty: map[string]StatusUpdate{}}
	r := newRunner(a, in)
	a.runners = map[string]*runner{in.Name: r}
	start := func(version uint64) {
		r.setTask("main", func(s *spec.TaskStatus) {
			s.State = "running"
			s.SecretVersions = map[string]uint64{"db": version}
		})
	}
	start(2)
	before := a.dirty[in.Name].Status
	start(3)
	a.report(in.Name, in.UID, before)
	if a.dirty[in.Name].Status.Tasks["main"].SecretVersions["db"] != 3 || before.Tasks["main"].SecretVersions["db"] != 2 {
		t.Fatal("late probe changed a launch version")
	}
}

// A restart for a changed file ends the run the way the spec says to stop
// it, not with a SIGTERM it may ignore for the next 30 seconds.
func TestRestartFollowsStopPolicy(t *testing.T) {
	f := newFakeAPI()
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: json.RawMessage(`{"data":{"level":"info"}}`)})
	a, _ := startAgent(t, f)
	f.put(instance("svc-1", `
  run: {exec: "sh -c 'trap \"\" TERM; trap \"exit 0\" INT; echo start; cat level; while :; do sleep 0.05; done'"}
  files: [{path: level, content: "${config.app.level}\n"}]
  stop: {signal: SIGINT, timeout: 20s}
  # service
`))
	waitFor(t, "start", func() bool { return strings.Contains(readLog(t, a, "svc-1", "main"), "start\ninfo") })
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: json.RawMessage(`{"data":{"level":"debug"}}`)})
	waitFor(t, "the restart", func() bool { return strings.Contains(readLog(t, a, "svc-1", "main"), "start\ndebug") })
}

// What runs here is asked for (by top) while instances start.
func TestRunningWhileStarting(t *testing.T) {
	f := newFakeAPI()
	a, _ := startAgent(t, f)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				a.running()
			}
		}
	}()
	for i := range 20 {
		f.put(instance(fmt.Sprintf("job-%d", i), "  run: {exec: 'true'}\n  sidecars: [{name: side, exec: 'sleep 5'}]\n"))
	}
	waitFor(t, "the jobs", func() bool {
		for i := range 20 {
			if f.get(fmt.Sprintf("job-%d", i)).Phase != spec.PhaseSucceeded {
				return false
			}
		}
		return true
	})
	close(stop)
	<-done
}

// A run stopped on purpose says what for, not that it exited -1 the way
// a crash would.
func TestRestartSaysWhy(t *testing.T) {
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
	in := instance("web-0", "  run: {exec: sleep 30}\n  ports: [http]\n  stop: {timeout: 1s}\n  # service\n")
	in.Owner = "Service/web"
	var s spec.InstanceSpec
	json.Unmarshal(in.Spec, &s)
	s.Template.Alive = &spec.Probe{HTTP: "/", Port: "http", Every: spec.Duration(50 * time.Millisecond), Failures: 2}
	in.Spec, _ = json.Marshal(s)
	f.put(in)
	waitFor(t, "running", func() bool { return f.get("web-0").Phase == spec.PhaseRunning })
	up.Store(false)
	waitFor(t, "the restart, and why", func() bool {
		st := f.get("web-0")
		return st.Restarts > 0 && st.RestartCause == "liveness" && st.Message == "main restarted: not alive: connection refused"
	})
	up.Store(true)
}
