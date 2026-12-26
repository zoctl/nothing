package ingress

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const tripOnce = "limits: {failureThreshold: 1, openFor: 10s, backendTimeout: 1s}"

func TestCircuitRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		status := 501
		calls := 0
		r := New(Config{Transport: limitedTransport(func(req *http.Request) (*http.Response, error) {
			calls++
			res, err := okTransport{}.RoundTrip(req)
			res.StatusCode = status
			return res, err
		})})
		o := canaryObjects(t, 50, "")
		// A Route with one backend, also served on /split as a canary.
		routes, err := spec.ParseYAML([]byte(`kind: Route
name: solo
spec:
  host: web.example.com
  path: /solo
  service: preview
  port: http
  limits: {failureThreshold: 2, openFor: 10s, backendTimeout: 1s}`))
		if err != nil {
			t.Fatal(err)
		}
		o = append(o, routes...)
		r.Update(o)
		check := func(code int) {
			t.Helper()
			if got := get(r, limitedHost, "/solo").Code; got != code {
				t.Fatalf("got %d, want %d", got, code)
			}
		}
		check(501)
		status = 404
		check(404)
		status = 502
		check(502)
		r.Update(o)
		check(502)
		check(503)
		time.Sleep(10*time.Second - time.Nanosecond)
		check(503)
		if calls != 4 {
			t.Fatalf("5xx replayed or circuit bypassed: %d calls", calls)
		}
		time.Sleep(time.Nanosecond)
		check(502) // one failed probe opens even at a threshold of two
		check(503)
		time.Sleep(10 * time.Second)
		status = 200
		check(200)
		status = 500
		check(500)
		check(500)
		check(503)
		for i, obj := range o {
			if obj.Name == "preview-1" {
				o[i] = obj.Clone()
				o[i].UID++
				break
			}
		}
		r.Update(o)
		check(500)
		check(500)
		check(503)
		route := routes[0].Clone()
		route.Generation++
		o[len(o)-1] = route
		r.Update(o)
		check(500)
		r.Update(nil)
		if len(r.circuits) != 0 {
			t.Fatal("removed circuit retained")
		}
	})
}

func TestCircuitSplit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := map[string]int{}
		r := New(Config{Transport: limitedTransport(func(req *http.Request) (*http.Response, error) {
			calls[req.URL.Host]++
			if req.URL.Host == "10.0.0.1:20000" {
				return okTransport{}.RoundTrip(req)
			}
			return nil, &netErr{}
		})})
		for i, want := range []int{200, 502, 200, 503, 200, 503} {
			r.Update(canaryObjects(t, 50, tripOnce))
			var rec *httptest.ResponseRecorder
			if i == 1 {
				rec = httptest.NewRecorder()
				r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "http://web.example.com/split", strings.NewReader("body")))
			} else {
				rec = get(r, limitedHost, "/split")
			}
			if rec.Code != want {
				t.Fatalf("request %d: got %d, want %d", i, rec.Code, want)
			}
		}
		if calls["10.0.0.2:20000"] != 1 || calls["10.0.0.1:21000"] != 1 || calls["10.0.0.1:20000"] != 3 {
			t.Fatalf("unexpected calls: %v", calls)
		}
		if get(r, limitedHost, "/").Code != 200 || calls["10.0.0.2:20000"] != 2 {
			t.Fatalf("other Route inherited circuit: %v", calls)
		}
	})
}

func TestCircuitOneProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		c := &circuit{threshold: 1, openFor: time.Second}
		late, _ := c.begin()
		first, _ := c.begin()
		first.finish(ctx, backendFailed)
		time.Sleep(time.Second)
		done := make(chan circuitTrial, 32)
		for range cap(done) {
			go func() { trial, _ := c.begin(); done <- trial }()
		}
		var probe circuitTrial
		for range cap(done) {
			if tr := <-done; tr.c != nil {
				if probe.c != nil {
					t.Fatal("concurrent probes")
				}
				probe = tr
			}
		}
		if probe.c == nil {
			t.Fatal("no probe")
		}
		late.finish(ctx, backendOK)
		if _, ok := c.begin(); ok {
			t.Fatal("late success displaced probe")
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		probe.finish(cancelled, backendFailed)
		next, ok := c.begin()
		if !ok {
			t.Fatal("client cancellation extended cooldown")
		}
		if _, ok := c.begin(); ok {
			t.Fatal("client cancellation closed breaker")
		}
		next.finish(ctx, backendOK)
		for range 2 {
			if _, ok := c.begin(); !ok {
				t.Fatal("successful probe did not restore backend")
			}
		}
	})
}

func TestCircuitTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		r := New(Config{Transport: limitedTransport(func(req *http.Request) (*http.Response, error) {
			if req.URL.Port() == "20000" {
				return okTransport{}.RoundTrip(req)
			}
			calls++
			<-req.Context().Done()
			return nil, req.Context().Err()
		})})
		r.Update(canaryObjects(t, 50, tripOnce))
		for i, want := range []int{200, 504, 200, 503} {
			if got := get(r, limitedHost, "/split").Code; got != want {
				t.Fatalf("request %d: %d, want %d", i, got, want)
			}
		}
		if calls != 1 {
			t.Fatalf("%d slow calls", calls)
		}
	})
}

func TestCircuitBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The first request has tried both primary backends. While it's
		// backing off, two more failures open both circuits.
		d := &failedDial{}
		r := New(Config{Transport: d})
		r.Update(canaryObjects(t, 1, "limits: {failureThreshold: 2, openFor: 10s, backendTimeout: 1s}"))
		done := make(chan int, 1)
		go func() { done <- get(r, limitedHost, "/split").Code }()
		synctest.Wait()
		if len(d.attempts) != 2 {
			t.Fatalf("first pass: %v", d.attempts)
		}
		if got := get(r, limitedHost, "/split").Code; got != 503 {
			t.Fatalf("second request: %d", got)
		}
		if got := <-done; got != 503 || len(d.attempts) != 4 {
			t.Fatalf("after backoff: %d %v", got, d.attempts)
		}
	})
}
