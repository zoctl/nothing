package ingress

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const activeCheck = "health: {path: /ready, every: 2s, timeout: 500ms}"

func TestRouteHealthValidation(t *testing.T) {
	for _, bad := range []string{
		"null", "{}", "{path: /ready}", "{every: 1s, timeout: 1s}",
		"{path: //example.com, every: 2s, timeout: 1s}", "{path: /../x, every: 2s, timeout: 1s}",
		"{path: '/?q=1', every: 2s, timeout: 1s}", "{path: /, every: 2s, timeout: 100000000}",
		"{path: /, every: 999ms, timeout: 500ms}", "{path: /, every: 6m, timeout: 1s}",
		"{path: /, every: 1m, timeout: 31s}", "{path: /, every: 1s, timeout: 2s}",
		"{path: /, every: 1s, timeout: 99ms}", "{path: /, every: 1s, timeout: 1s}, grpc: true",
	} {
		if _, err := spec.ParseYAML([]byte("kind: Route\nname: web\nspec: {host: web.example.com, service: web, health: " + bad + "}")); err == nil {
			t.Errorf("accepted health %s", bad)
		}
	}
}

func healthObjects(t *testing.T, extra string) []*spec.Object {
	t.Helper()
	o := canaryObjects(t, 50, "")
	routes, err := spec.ParseYAML([]byte("kind: Route\nname: solo\nspec:\n  host: web.example.com\n  path: /solo\n  service: preview\n  port: http\n  " + activeCheck + "\n  " + extra))
	if err != nil {
		t.Fatal(err)
	}
	return append(o, routes...)
}

func TestRouteHealthLifecycle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var status, calls, ended atomic.Int32
		r := New(Config{HealthContext: ctx, Transport: limitedTransport(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path != "/ready" {
				return okTransport{}.RoundTrip(req)
			}
			if req.Method != "GET" || req.Host != limitedHost || req.URL.String() != "http://10.0.0.1:21000/ready" {
				t.Errorf("bad check: %s %s %s", req.Method, req.Host, req.URL)
			}
			calls.Add(1)
			defer ended.Add(1)
			code := status.Load()
			if code == 0 {
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			res, err := okTransport{}.RoundTrip(req)
			res.StatusCode = int(code)
			return res, err
		})})
		o := healthObjects(t, "")
		check := func(want int) {
			t.Helper()
			synctest.Wait()
			if got := get(r, limitedHost, "/solo").Code; got != want {
				t.Fatalf("got %d want %d, %d probes", got, want, calls.Load())
			}
		}
		r.Update(o)
		check(503) // blocked initial probe
		time.Sleep(500 * time.Millisecond)
		check(503)
		if ended.Load() != 1 {
			t.Fatal("check outlived timeout")
		}
		status.Store(204)
		time.Sleep(1500 * time.Millisecond)
		check(200)
		for range 10 {
			r.Update(healthObjects(t, ""))
		}
		check(200)
		if calls.Load() != 2 {
			t.Fatalf("refresh restarted check: %d", calls.Load())
		}
		status.Store(302)
		time.Sleep(2 * time.Second)
		check(503)
		status.Store(200)
		time.Sleep(2 * time.Second)
		check(200)
		status.Store(0)
		// Same address, new identity. Never borrow the old pass.
		i := len(o) - 2
		o[i] = o[i].Clone()
		o[i].UID++
		r.Update(o)
		check(503)
		if calls.Load() != 5 || ended.Load() != 4 {
			t.Fatal("replacement did not get a new probe")
		}
		r.Update(nil)
		synctest.Wait()
		if ended.Load() != 5 || len(r.probes) != 0 {
			t.Fatal("removed probe still running")
		}
		status.Store(200)
		r.Update(o)
		check(200)
		time.Sleep(probeTableTTL)
		check(503)
		before := calls.Load()
		time.Sleep(4 * time.Second)
		check(503)
		if calls.Load() != before {
			t.Fatal("probing from an expired table")
		}
		r.Update(o)
		check(200)
		cancel()
		check(503)
	})
}

func TestRouteHealthQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := healthObjects(t, "")
		check := func(r *Router, want int) {
			t.Helper()
			synctest.Wait()
			if got := get(r, limitedHost, "/solo").Code; got != want {
				t.Fatalf("got %d, want %d", got, want)
			}
		}
		closed := New(Config{Transport: okTransport{}})
		closed.Update(o)
		check(closed, 503) // no supervisor to run checks
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r := New(Config{HealthContext: ctx, Transport: okTransport{}})
		r.Update(o)
		check(r, 200)
		// Occupy all slots across the next scheduled request and its deadline.
		for range cap(r.probeSlots) {
			r.probeSlots <- struct{}{}
		}
		time.Sleep(2 * time.Second)
		check(r, 200)
		time.Sleep(500 * time.Millisecond)
		check(r, 503)
		<-r.probeSlots
		check(r, 200)
	})
}

func TestRouteHealthSplit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var probes atomic.Int32
		requests := 0
		r := New(Config{HealthContext: ctx, Transport: limitedTransport(func(req *http.Request) (*http.Response, error) {
			res, err := okTransport{}.RoundTrip(req)
			if req.URL.Path == "/ready" {
				probes.Add(1)
				if req.URL.Host != "10.0.0.1:20000" {
					res.StatusCode = 500
				}
			} else {
				if req.URL.Host != "10.0.0.1:20000" {
					t.Errorf("unhealthy backend %s got traffic", req.URL.Host)
				}
				requests++
				if requests == 2 {
					res.StatusCode = 502
				}
			}
			return res, err
		})})
		r.Update(canaryObjects(t, 50, activeCheck+"\n  "+tripOnce))
		synctest.Wait()
		if probes.Load() != 3 {
			t.Fatalf("%d probes", probes.Load())
		}
		check := func(want int) {
			t.Helper()
			if got := get(r, limitedHost, "/split").Code; got != want {
				t.Fatalf("got %d want %d", got, want)
			}
		}
		check(200)
		check(503)
		check(502)
		check(503)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		check(503) // active success can't reset a passive breaker
		check(503)
		time.Sleep(8 * time.Second)
		synctest.Wait()
		check(200)
		if requests != 3 {
			t.Fatalf("%d client requests sent", requests)
		}
	})
}

func TestRouteHealthTLS(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ca, pair := backendCert(t)
		var hits atomic.Int32
		plain := limitedTransport(func(*http.Request) (*http.Response, error) {
			t.Error("sent in clear")
			return nil, &netErr{}
		})
		r := New(Config{HealthContext: ctx, Transport: plain, DialContext: func(context.Context, string, string) (net.Conn, error) {
			client, server := net.Pipe()
			go func() {
				defer server.Close()
				conn := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{pair}})
				req, err := http.ReadRequest(bufio.NewReader(conn))
				if err != nil {
					return
				}
				defer req.Body.Close()
				if req.Host != limitedHost || conn.ConnectionState().ServerName != "preview.nothing" || req.URL.Path != "/ready" {
					t.Error("wrong probe target")
				}
				hits.Add(1)
				fmt.Fprint(conn, "HTTP/1.1 204 No Content\r\n\r\n")
			}()
			return client, nil
		}})
		o := healthObjects(t, "backendTLS: tls")
		r.Update(o)
		synctest.Wait()
		if len(r.probes) != 0 || get(r, limitedHost, "/solo").Code != 503 {
			t.Fatal("missing Secret didn't block probe and traffic")
		}
		apply := func(root string) bool {
			sec := &spec.Secret{Meta: spec.Meta{Kind: spec.KindSecret, Name: "tls"}, Spec: spec.SecretSpec{Data: spec.StringMap{"ca": root}}}
			r.Update(append(o, sec.Object()))
			synctest.Wait()
			addr, _, _ := r.match(limitedHost, "/solo").pick(0)
			return addr != ""
		}
		if !apply(string(ca)) || hits.Load() != 1 {
			t.Fatal("TLS probe didn't pass")
		}
		if apply(testCA(t)) || hits.Load() != 1 {
			t.Fatal("new trust roots inherited a pass")
		}
	})
}
