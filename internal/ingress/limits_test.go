package ingress

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestRouteLimitsValidation(t *testing.T) {
	for _, bad := range []string{
		"null", "{}", "{burst: 2}", "{requestsPerSecond: -1}", "{maxInFlight: -1}",
		"{backendTimeout: -1s}", "{backendTimeout: 0s}", "{maxInFlight: 2, requestsPerSecond: null}",
		"{requestsPerSecond: 1, burst: -1}", "{requestsPerSecond: 2147483648}",
		"{maxInFlight: 2, backendTimeout: 3}", "{maxInFlight: 2, backendTimeout: ''}",
		"{failureThreshold: 1, openFor: 1m}", "{backendTimeout: 1s, failureThreshold: 1}",
		"{backendTimeout: 1s, openFor: 1m}", "{backendTimeout: 1s, failureThreshold: -1, openFor: 1m}",
		"{backendTimeout: 1s, failureThreshold: 1, openFor: 0s}", "{backendTimeout: 1s, failureThreshold: 1, openFor: 1}",
	} {
		if _, err := spec.ParseYAML([]byte("kind: Route\nname: web\nspec: {host: web.example.com, service: web, limits: " + bad + "}")); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

const limitedHost = "web.example.com"

func TestRouteLimitsSplit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// The first accepted request retries on the other primary. Neither
		// the retry nor a rejected request advances the canary counter.
		b := &backends{down: map[string]bool{"10.0.0.2:20000": true}}
		r := New(Config{Transport: b})
		refresh := func(uid uint64) {
			objects := canaryObjects(t, 50, "limits: {requestsPerSecond: 2}")
			for _, o := range objects {
				if o.Name == "split" {
					o.UID = uid
				}
			}
			r.Update(objects)
		}
		check := func(want int, body string) {
			t.Helper()
			w := get(r, limitedHost, "/split")
			if w.Code != want || !strings.Contains(w.Body.String(), body) || want == 429 && w.Header().Get("Retry-After") != "1" {
				t.Fatalf("want %d %s, got %d %s", want, body, w.Code, w.Body)
			}
		}
		refresh(1)
		check(200, ":20000 ")
		refresh(1)
		check(429, "")
		if get(r, limitedHost, "/").Code != 200 {
			t.Fatal("limited an unrelated route")
		}
		time.Sleep(499 * time.Millisecond)
		check(429, "")
		time.Sleep(time.Millisecond)
		check(200, ":21000 ")
		check(429, "")
		refresh(2)
		check(200, ":20000 ")
		r.Update(objs(t))
		if len(r.gates) != 0 {
			t.Fatal("kept removed route")
		}
	})
}

func TestRouteLimitsBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := New(Config{Transport: okTransport{}})
		r.Update(canaryObjects(t, 50, "limits: {requestsPerSecond: 1, burst: 3}"))
		for range 2 {
			done := make(chan int, 20)
			for range 20 {
				go func() { done <- get(r, limitedHost, "/split").Code }()
			}
			accepted := 0
			for range 20 {
				switch code := <-done; code {
				case 200:
					accepted++
				case 429:
				default:
					t.Fatalf("code %d", code)
				}
			}
			if accepted != 3 {
				t.Fatalf("accepted %d", accepted)
			}
			time.Sleep(time.Hour)
		}
	})
}

type limitedTransport func(*http.Request) (*http.Response, error)

func (f limitedTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRouteLimitsStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader, writer := io.Pipe()
		defer writer.Close()
		r := New(Config{Transport: limitedTransport(func(req *http.Request) (*http.Response, error) {
			go func() { <-req.Context().Done(); reader.CloseWithError(req.Context().Err()) }()
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: reader}, nil
		})})
		const limits = "limits: {maxInFlight: 1, backendTimeout: 1s}"
		r.Update(canaryObjects(t, 50, limits))
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- get(r, limitedHost, "/split") }()
		synctest.Wait()
		time.Sleep(5 * time.Second)
		r.Update(canaryObjects(t, 50, "limits: {maxInFlight: 1, requestsPerSecond: 3}"))
		if got := get(r, limitedHost, "/split").Code; got != 429 {
			t.Fatalf("busy stream: %d", got)
		}
		if _, err := io.WriteString(writer, "late data"); err != nil {
			t.Fatal(err)
		}
		writer.Close()
		if rec := <-done; rec.Code != 200 || rec.Body.String() != "late data" {
			t.Fatalf("stream: %d %q", rec.Code, rec.Body)
		}
		if !r.gates["split"].enter() {
			t.Fatal("stream leaked its slot")
		}
		r.gates["split"].leave()
	})
}

func TestRouteLimitsTimeout(t *testing.T) {
	for _, mode := range []string{"dial", "retry", "backoff", "late response"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				r := New(Config{Transport: limitedTransport(func(req *http.Request) (*http.Response, error) {
					calls++
					if mode == "backoff" {
						return nil, &netErr{}
					}
					if mode == "retry" && calls == 1 {
						time.Sleep(40 * time.Millisecond)
						return nil, &netErr{}
					}
					<-req.Context().Done()
					if mode == "late response" {
						return okTransport{}.RoundTrip(req)
					}
					return nil, req.Context().Err()
				})})
				r.Update(canaryObjects(t, 50, "limits: {backendTimeout: 100ms, maxInFlight: 1}"))
				start := time.Now()
				w := get(r, limitedHost, "/split")
				want := 1
				if mode == "retry" || mode == "backoff" {
					want = 2
				}
				if w.Code != 504 || calls != want || time.Since(start) != 100*time.Millisecond {
					t.Fatalf("response %d after %v (%d calls)", w.Code, time.Since(start), calls)
				}
				if get(r, limitedHost, "/split").Code != 504 {
					t.Fatal("timeout leaked a slot")
				}
			})
		})
	}
}
