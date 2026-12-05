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
		return st.Restarts > 0 && st.Message == "main restarted: not alive: connection refused"
	})
	up.Store(true)
}
