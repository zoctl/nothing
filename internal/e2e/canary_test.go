package e2e

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func canaryCluster(t *testing.T, fail *atomic.Bool) *cluster {
	t.Helper()
	c := newCluster(t, 3, "n1", "n2")
	for _, name := range []string{"web", "candidate"} {
		c.apply(fmt.Sprintf(`kind: Service
name: %s
spec:
  run: {exec: 'sleep 60'}
  ports: [http]
  ready: {http: /ready}
`, name))
		in := c.ready("Service/"+name, 1, 1, 10*time.Second)[0]
		addr := fmt.Sprintf("127.0.0.%s:%d", in.Spec.Node[1:], in.Spec.Ports["http"])
		c.net.set(addr, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if name == "candidate" && fail.Load() {
				w.WriteHeader(503)
				return
			}
			w.WriteHeader(204)
		}))
	}
	return c
}

func canaryRoute(name, steps string) string {
	return fmt.Sprintf(`kind: Route
name: %s
spec:
  host: %s.example.com
  service: web
  canaryService: candidate
  port: http
  limits: {backendTimeout: 1s}
  canarySteps: [%s]
  canaryMetrics: {ingress: [n1, n2], minRequests: 4, maxP99: 1s}
`, name, name, steps)
}

func (c *cluster) readRoute(name string) *spec.Route {
	c.t.Helper()
	leader := c.servers[c.leader()]
	if leader == nil {
		return &spec.Route{}
	}
	o := leader.Store().Get(spec.KindRoute, name)
	if o == nil {
		return &spec.Route{}
	}
	r, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](o)
	if err != nil {
		c.t.Fatal(err)
	}
	return r
}

func (c *cluster) canaryTraffic(name string) {
	for _, a := range c.agents {
		for range 2 {
			a.router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "http://"+name+".example.com/", nil))
		}
	}
}

func TestCanaryMetrics(t *testing.T) {
	var fail atomic.Bool
	c := canaryCluster(t, &fail)
	// The Routes share a creation index, backend sets and initial clock.
	const steps = "{weight: 50, observe: 1s}, {weight: 100, manual: true}"
	c.apply(canaryRoute("split", steps) + "---\n" + canaryRoute("quiet", steps))
	read, traffic := c.readRoute, c.canaryTraffic
	gate := func(name string, after uint64) *spec.Route {
		var r *spec.Route
		c.eventually("measured manual gate", 12*time.Second, func() error {
			traffic(name)
			r = read(name)
			if r.Status.MetricTerm <= after || r.Status.Weight != 50 || r.Status.Awaiting != 100 {
				return fmt.Errorf("status %+v", r.Status)
			}
			return nil
		})
		return r
	}
	old := gate("split", 0)
	c.stopServer(c.leader())
	next := gate("split", old.Status.MetricTerm)
	if old.Status.MetricTerm == next.Status.MetricTerm || old.Version == next.Version {
		t.Fatal("old gate survived election")
	}
	if err := c.do("POST", fmt.Sprintf("/v1/routes/split/promote/%d/100", old.Version), nil, nil); err == nil {
		t.Fatal("accepted stale approval")
	}
	fail.Store(true)
	c.eventually("automatic rollback while awaiting approval", 8*time.Second, func() error {
		traffic("split")
		s := read("split").Status
		if s.Phase != "rolledBack" || s.Weight != 0 || s.Awaiting != 0 || s.Reason != "canary HTTP error budget exceeded" {
			return fmt.Errorf("status %+v", s)
		}
		return nil
	})
	if s := read("quiet").Status; s.Weight != 50 || s.Awaiting != 0 || s.Phase != "measuring" {
		t.Fatalf("quiet route inherited traffic: %+v", s)
	}
	fail.Store(false)
	quiet := gate("quiet", 0)
	if err := c.do("POST", fmt.Sprintf("/v1/routes/quiet/promote/%d/100", quiet.Version), nil, nil); err != nil {
		t.Fatal(err)
	}
	if s := read("quiet").Status; s.Phase != "promoted" || s.Weight != 100 || s.Awaiting != 0 || s.MetricTerm != 0 || s.Reason != "" {
		t.Fatalf("manual promotion: %+v", s)
	}
}

func TestCanaryCutover(t *testing.T) {
	var fail atomic.Bool
	c := canaryCluster(t, &fail)
	timed := strings.Replace(canaryRoute("timed", "{weight: 100, observe: 1s}"), "maxP99: 1s", "maxP99: 1s, progressDeadline: 2m", 1)
	c.apply(canaryRoute("manual", "{weight: 100, manual: true, observe: 1s}") + "---\n" +
		canaryRoute("auto", "{weight: 50, observe: 1s}, {weight: 100, observe: 1s}") + "---\n" + timed)
	var gate *spec.Route
	c.eventually("blue-green approval", 10*time.Second, func() error {
		gate = c.readRoute("manual")
		if s := gate.Status; s.Phase != "verifying" || s.Weight != 0 || s.Awaiting != 100 {
			return fmt.Errorf("status %+v", s)
		}
		return nil
	})
	if err := c.do("POST", fmt.Sprintf("/v1/routes/manual/promote/%d/100", gate.Version), nil, nil); err != nil {
		t.Fatal(err)
	}
	// Pass the first automatic step. Hold all Routes at 100% with no
	// further requests: neither approval nor the old samples are enough.
	c.eventually("automatic cutover", 10*time.Second, func() error {
		s := c.readRoute("auto").Status
		if s.Weight != 100 {
			c.canaryTraffic("auto")
			return fmt.Errorf("status %+v", s)
		}
		return nil
	})
	quiet := func(after uint64) uint64 {
		t.Helper()
		var term uint64
		c.eventually("fresh full-traffic baselines", 10*time.Second, func() error {
			for name, phase := range map[string]string{"manual": "verifying", "auto": "verifying", "timed": "timed"} {
				s := c.readRoute(name).Status
				if s.MetricTerm <= after || s.Phase != phase || s.Weight != 100 || s.Awaiting != 0 || s.Reason != "waiting for minimum canary requests" {
					return fmt.Errorf("%s: %+v", name, s)
				}
				term = s.MetricTerm
			}
			return nil
		})
		return term
	}
	check := func(r *spec.Route, phase string, weight int, confirmed bool) {
		t.Helper()
		pin := api.CanaryRevision{Name: r.Name, UID: r.UID, Generation: r.Generation}
		want := api.CanaryResult{CanaryRevision: pin, Phase: phase, Weight: weight, Confirmed: confirmed}
		c.eventually(r.Name+" check "+phase, 10*time.Second, func() error {
			var got api.CanaryResult
			if err := c.do("GET", "/v1/"+pin.Read(), nil, &got); err != nil {
				return err
			}
			if got != want {
				return fmt.Errorf("got %+v, want %+v", got, want)
			}
			return nil
		})
	}
	term := quiet(0)
	auto := c.readRoute("auto")
	check(auto, "verifying", 100, false)
	bounded := c.readRoute("timed")
	check(bounded, "timed", 100, false)
	c.apply(strings.Replace(timed, "spec:", "labels: {group: blue}\nspec:", 1))
	c.stopServer(c.leader())
	quiet(term)
	if d := bounded.Status.Deadline; d.IsZero() || c.readRoute("timed").Status.Deadline != d {
		t.Fatal("label edit or election changed the deadline")
	}
	check(gate, "verifying", 100, false)
	finish := func(name, phase string, weight int, reason string) {
		t.Helper()
		c.eventually(name+" "+phase, 10*time.Second, func() error {
			c.canaryTraffic(name)
			s := c.readRoute(name).Status
			if s.Phase != phase || s.Weight != weight || s.Reason != reason || s.MetricTerm != 0 || !s.Since.IsZero() {
				return fmt.Errorf("status %+v", s)
			}
			return nil
		})
	}
	finish("auto", "promoted", 100, "")
	check(auto, "promoted", 100, true)
	finish("timed", "promoted", 100, "")
	check(bounded, "promoted", 100, true)
	fail.Store(true)
	finish("manual", "rolledBack", 0, "canary HTTP error budget exceeded")
	check(gate, "rolledBack", 0, false)
}
