// Package ingress is the agent's built-in HTTP router: a request whose Host
// (and path prefix) matches a Route goes to one of its service's ready
// instances. A route with backendTLS is dialed in TLS, the backend's
// certificate checked for serverName under ca from that Secret, showing
// its cert and key as the client's.
package ingress

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// maxReplay is the largest request body kept to send to another instance.
const maxReplay = 4 << 20

type Config struct {
	Node string // local name for canary reporting
	Logf func(format string, args ...any)
	// TryFor is how long a request keeps trying other instances (5s).
	TryFor time.Duration
	// HealthContext ends active checks with the supervisor. Without it,
	// Routes requiring checks never admit traffic.
	HealthContext context.Context
	// Tests can replace the cleartext transports or dial in memory.
	Transport   http.RoundTripper
	DialContext func(context.Context, string, string) (net.Conn, error)
}

type route struct {
	name, path string
	pool
	canary       *pool
	percent      uint64
	turns        *splitTurns
	gate         *routeGate
	meter        *canaryMeter
	grpc         bool
	previewUntil time.Time
	timeout      time.Duration
}

// Keep the Service choice independent of each pool's round robin. A shared
// counter would skip half the instances on a 50/50 split.
type splitTurns struct {
	weight, primary, canary atomic.Uint64
}

type pool struct {
	service  string
	set      string              // ready backend fingerprint on measured Routes
	backends []string            // host:port
	circuits map[string]*circuit // by backend address, only when enabled
	health   map[string]*healthProbe
	rt       http.RoundTripper
	scheme   string
	broken   string // why it can't be served: its TLS isn't set up
}

type Router struct {
	cfg    Config
	routes atomic.Pointer[map[string][]*route] // by host, longest path first
	next   atomic.Uint64

	// read is what the last Update read out of each object, by the
	// object itself: a watch brings back the objects it brought before
	// for everything that didn't change. Only Update touches it.
	updating   sync.Mutex
	read       map[*spec.Object]any
	spare      map[*spec.Object]any   // the one before read, to fill next
	splits     map[string]*splitTurns // by Route name, across watches
	meters     map[string]*canaryMeter
	gates      map[string]*routeGate
	circuits   map[backendKey]*circuit
	probes     map[probeKey]*healthProbe
	probeSlots chan struct{}

	mu       sync.Mutex
	plain    http.RoundTripper
	h2c      http.RoundTripper
	secure   map[tlsKey]*http.Transport
	lastWarn string
}

type tlsKey struct {
	ca, cert, key, serverName string
	grpc                      bool
}

func New(cfg Config) *Router {
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if cfg.TryFor == 0 {
		cfg.TryFor = 5 * time.Second
	}
	r := &Router{cfg: cfg, plain: cfg.Transport, h2c: cfg.Transport, secure: map[tlsKey]*http.Transport{}}
	if cfg.Transport == nil {
		r.plain = cfg.newTransport(nil)
		h2 := cfg.newTransport(nil)
		h2.Protocols = new(http.Protocols)
		h2.Protocols.SetUnencryptedHTTP2(true)
		r.h2c = h2
	}
	empty := map[string][]*route{}
	r.routes.Store(&empty)
	return r
}

func (cfg Config) newTransport(tc *tls.Config) *http.Transport {
	dial := cfg.DialContext
	if dial == nil {
		dial = (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	}
	return &http.Transport{
		DialContext:           dial,
		TLSClientConfig:       tc,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 5 * time.Minute,
		ForceAttemptHTTP2:     tc != nil,
	}
}

// singleWrite gives a probe, RPC or split Route write its own connection.
// Transport can replay even a POST with an Idempotency-Key on a reused
// connection. A ClientConn uses the backend's TLS settings but can't redial.
type singleWrite struct {
	transport *http.Transport
	conn      *http.ClientConn
}

func (s *singleWrite) RoundTrip(req *http.Request) (*http.Response, error) {
	t := s.transport
	if proxy := t.Proxy; proxy != nil {
		// NewClientConn asks Proxy about a synthetic GET. Route by the
		// actual rewritten request without changing the shared transport.
		t = t.Clone()
		t.Proxy = func(*http.Request) (*url.URL, error) { return proxy(req) }
	}
	conn, err := t.NewClientConn(req.Context(), req.URL.Scheme, req.URL.Host)
	if err != nil {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}
	s.conn = conn
	return conn.RoundTrip(req)
}

func (s *singleWrite) close() {
	if s.conn != nil {
		s.conn.Close()
	}
}

// Update rebuilds the table from the cluster's Routes, Instances, Nodes
// and Secrets (open).
// backend is what a route needs of an instance: every watch brings every
// instance of the cluster, and most of one is its template.
type backend struct {
	identity   spec.CanaryBackend
	PreviewUID uint64         `json:"previewUID"`
	Node       string         `json:"node"`
	Desired    string         `json:"desired"`
	Ports      map[string]int `json:"ports"`
	Template   struct {
		Ports []spec.Port `json:"ports"`
	} `json:"template"`

	// The address last made of it, and the node IP and port it was made
	// from: the same again on the next watch, for nearly all of them.
	ip   string
	port int
	addr string
}

// at is the backend's address on its node.
func (b *backend) at(ip string, port int) string {
	if b.addr == "" || b.ip != ip || b.port != port {
		b.ip, b.port, b.addr = ip, port, net.JoinHostPort(ip, strconv.Itoa(port))
	}
	return b.addr
}

// backendOf is o as a backend, or nil for an instance that takes no
// requests: its status is read first, and its spec only when it does.
func backendOf(o *spec.Object) *backend {
	var st struct {
		ReadySince time.Time `json:"readySince"`
		Phase      string    `json:"phase"`
		Ready      bool      `json:"ready"`
	}
	if len(o.Status) == 0 || json.Unmarshal(o.Status, &st) != nil || st.Phase != spec.PhaseRunning || !st.Ready {
		return nil
	}
	var in backend
	if json.Unmarshal(o.Spec, &in) != nil || in.Desired != spec.DesiredRun {
		return nil
	}
	in.identity = spec.CanaryBackend{Name: o.Name, UID: o.UID, ReadySince: st.ReadySince}
	return &in
}

func (r *Router) Update(objs []*spec.Object) {
	r.updating.Lock()
	defer r.updating.Unlock()
	// As large as the cluster and filled on every watch: the one before
	// last is emptied and used again.
	read := r.spare
	if read == nil {
		read = make(map[*spec.Object]any, len(r.read))
	}
	clear(read)
	defer func() { r.read, r.spare = read, r.read }()
	ips := map[string]string{}
	secrets := map[string]map[string]string{}
	var routes []*spec.Route
	instances := map[string][]*backend{} // by owner, the ones that take requests
	for _, o := range objs {
		switch o.Kind {
		case spec.KindNode:
			var st struct {
				IP    string `json:"ip"`
				Ready bool   `json:"ready"`
			}
			if json.Unmarshal(o.Status, &st) == nil && st.Ready {
				ips[o.Name] = st.IP
			}
		case spec.KindSecret:
			var s spec.SecretSpec
			if json.Unmarshal(o.Spec, &s) == nil {
				secrets[o.Name] = s.Data
			}
		case spec.KindRoute:
			rt, ok := r.read[o].(*spec.Route)
			if !ok {
				var err error
				if rt, err = spec.Decode[spec.RouteSpec, spec.RouteStatus](o); err != nil {
					continue
				}
			}
			read[o] = rt
			routes = append(routes, rt)
		case spec.KindInstance:
			in, ok := r.read[o].(*backend) // nil for one that takes no requests
			if !ok {
				in = backendOf(o)
			}
			read[o] = in
			if in != nil {
				instances[o.Owner] = append(instances[o.Owner], in)
			}
		}
	}
	m := map[string][]*route{}
	used := map[http.RoundTripper]bool{}
	var circuits map[backendKey]*circuit
	var probes map[probeKey]*healthProbe
	var tableUntil *time.Time
	poolFor := func(rt *spec.Route, service string) pool {
		x := pool{service: service, scheme: "http", rt: r.plain}
		if rt.Spec.BackendTLS != "" {
			serverName := rt.Spec.ServerName
			if serverName == "" {
				serverName = service + ".nothing"
			}
			t, err := r.transport(rt.Spec.BackendTLS, secrets[rt.Spec.BackendTLS], serverName, rt.Spec.GRPC)
			if err != nil {
				// Never in the clear instead: the route asked for TLS.
				r.warn("ingress: route %s: %v", rt.Name, err)
				x.broken = err.Error()
			} else {
				x.rt, x.scheme = t, "https"
				used[t] = true
			}
		} else if rt.Spec.GRPC {
			x.rt = r.h2c
		}
		ins := instances[spec.KindService+"/"+service]
		if len(ins) > 0 {
			x.backends = make([]string, 0, len(ins))
		}
		staged := len(rt.Spec.CanarySteps) > 0 && service == rt.Spec.CanaryService
		var set []spec.CanaryBackend
		for _, in := range ins {
			// Don't route by name alone across a delete and recreate, even
			// if the watch spans both versions of the preview.
			if !rt.PreviewUntil.IsZero() || in.PreviewUID != 0 {
				if rt.PreviewUntil.IsZero() || rt.UID == 0 || rt.UID != in.PreviewUID {
					continue
				}
			}
			port := rt.Spec.Port
			if port == "" && len(in.Template.Ports) > 0 {
				port = in.Template.Ports[0].Name
			}
			p, ok := in.Ports[port]
			ip := ips[in.Node]
			if !ok || ip == "" {
				continue
			}
			addr := in.at(ip, p)
			member := in.identity
			member.IP, member.Port = ip, p
			if staged || rt.Spec.CanaryMetrics != nil {
				set = append(set, member)
			}
			key := backendKey{rt.Name, service, rt.UID, rt.Generation, member}
			if h := rt.Spec.Health; h != nil && x.broken == "" {
				if probes == nil {
					probes = make(map[probeKey]*healthProbe)
					until := time.Now().Add(probeTableTTL)
					tableUntil = &until
				}
				if x.health == nil {
					x.health = make(map[string]*healthProbe, len(ins))
				}
				x.health[addr] = r.probeFor(probes, key, *h, rt.Spec.Host, addr, &x, tableUntil)
			}
			if l := rt.Spec.Limits; l != nil && l.FailureThreshold > 0 {
				if circuits == nil {
					circuits = make(map[backendKey]*circuit)
				}
				if x.circuits == nil {
					x.circuits = make(map[string]*circuit, len(ins))
				}
				c := r.circuits[key]
				if c == nil {
					c = &circuit{threshold: l.FailureThreshold, openFor: l.OpenFor.D()}
				}
				circuits[key], x.circuits[addr] = c, c
			}
			x.backends = append(x.backends, addr)
		}
		if staged || rt.Spec.CanaryMetrics != nil {
			x.set = spec.CanarySet(set)
		}
		if staged && x.set != rt.Status.Backends {
			x.backends = nil
		}
		sort.Strings(x.backends)
		return x
	}
	splits := make(map[string]*splitTurns)
	gates := make(map[string]*routeGate)
	var meters map[string]*canaryMeter
	for _, rt := range routes {
		x := &route{name: rt.Name, path: rt.Spec.Path, pool: poolFor(rt, rt.Spec.Service), grpc: rt.Spec.GRPC}
		x.previewUntil = rt.PreviewUntil
		if l := rt.Spec.Limits; l != nil {
			x.timeout = l.BackendTimeout.D()
			if l.RequestsPerSecond > 0 || l.MaxInFlight > 0 {
				x.gate = gateFor(r.gates[rt.Name], rt.UID, *l)
				gates[rt.Name] = x.gate
			}
		}
		if rt.Spec.CanaryService != "" {
			canary := poolFor(rt, rt.Spec.CanaryService)
			weight, _ := spec.CanaryTraffic(rt)
			x.canary, x.percent = &canary, uint64(weight)
			x.turns = r.splits[rt.Name]
			if x.turns == nil {
				x.turns = &splitTurns{}
			}
			splits[rt.Name] = x.turns
			if window := measurement(rt, r.cfg.Node, x.set, canary.set); window != "" {
				if meters == nil {
					meters = make(map[string]*canaryMeter)
				}
				x.meter = r.meters[window]
				if x.meter == nil {
					x.meter = newCanaryMeter(window, rt.Spec.CanaryMetrics.MaxP99.D())
				}
				meters[window] = x.meter
			}
		}
		m[rt.Spec.Host] = append(m[rt.Spec.Host], x)
	}
	r.meters = meters
	r.splits, r.gates, r.circuits = splits, gates, circuits
	for _, list := range m {
		sort.Slice(list, func(i, j int) bool {
			if len(list[i].path) != len(list[j].path) {
				return len(list[i].path) > len(list[j].path)
			}
			return list[i].name < list[j].name
		})
	}
	r.routes.Store(&m)
	for k, p := range r.probes {
		if probes[k] == nil {
			p.cancel()
		}
	}
	r.probes = probes
	// Transports of secrets that changed or went: requests on the way keep
	// theirs, and its idle connections close.
	r.mu.Lock()
	for key, t := range r.secure {
		if !used[t] {
			delete(r.secure, key)
			t.CloseIdleConnections()
		}
	}
	r.mu.Unlock()
}

// transport is the TLS transport for a secret's ca, cert and key.
func (r *Router) transport(secret string, data map[string]string, serverName string, grpc bool) (*http.Transport, error) {
	if data == nil {
		return nil, fmt.Errorf("no secret %q", secret)
	}
	key := tlsKey{data["ca"], data["cert"], data["key"], serverName, grpc}
	r.mu.Lock()
	defer r.mu.Unlock()
	if t := r.secure[key]; t != nil {
		return t, nil
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(data["ca"])) {
		return nil, fmt.Errorf("secret %s has no usable ca", secret)
	}
	tc := &tls.Config{RootCAs: pool, ServerName: serverName, MinVersion: tls.VersionTLS12}
	if data["cert"] != "" || data["key"] != "" {
		cert, err := tls.X509KeyPair([]byte(data["cert"]), []byte(data["key"]))
		if err != nil {
			return nil, fmt.Errorf("secret %s cert and key: %v", secret, err)
		}
		tc.Certificates = []tls.Certificate{cert}
	}
	t := r.cfg.newTransport(tc)
	if grpc {
		t.Protocols = new(http.Protocols)
		t.Protocols.SetHTTP2(true)
		// A peer with no ALPN must never receive the RPC over HTTP/1.
		tc.VerifyConnection = func(cs tls.ConnectionState) error {
			if cs.NegotiatedProtocol != "h2" {
				return errors.New("gRPC backend did not negotiate HTTP/2")
			}
			return nil
		}
	}
	r.secure[key] = t
	return t, nil
}

func (r *Router) warn(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	r.mu.Lock()
	defer r.mu.Unlock()
	if msg != r.lastWarn {
		r.cfg.Logf("%s", msg)
		r.lastWarn = msg
	}
}

// copyBufs lends the proxy its 32K copy buffers, which it would make
// anew for every response.
type copyBufs struct{}

var copyBuf = sync.Pool{New: func() any { b := make([]byte, 32<<10); return &b }}

func (copyBufs) Get() []byte  { return *copyBuf.Get().(*[]byte) }
func (copyBufs) Put(b []byte) { copyBuf.Put(&b) }

func (r *Router) match(host, path string) *route {
	for _, rt := range (*r.routes.Load())[host] {
		p := strings.TrimSuffix(rt.path, "/")
		if p == "" || path == p || strings.HasPrefix(path, p+"/") {
			return rt
		}
	}
	return nil
}

func (r *Router) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	host := strings.ToLower(req.Host)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimSuffix(host, ".")
	matched := r.match(host, req.URL.Path)
	if matched == nil {
		if req.URL.Path == "/healthz" {
			fmt.Fprintln(w, "ok")
			return
		}
		http.Error(w, "No service here.", http.StatusNotFound)
		return
	}
	if !matched.previewUntil.IsZero() && !time.Now().Before(matched.previewUntil) {
		http.Error(w, "Preview expired.", http.StatusGone)
		return
	}
	if matched.grpc {
		if req.ProtoMajor != 2 || req.Method != http.MethodPost {
			http.Error(w, "gRPC requires HTTP/2 POST.", http.StatusBadRequest)
			return
		}
		media, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
		codec, tagged := strings.CutPrefix(media, "application/grpc+")
		if err != nil || media != "application/grpc" && !(tagged && codec != "") {
			http.Error(w, "Expected application/grpc.", http.StatusUnsupportedMediaType)
			return
		}
	}
	if gate := matched.gate; gate != nil {
		if !gate.enter() {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "Route is busy.", http.StatusTooManyRequests)
			return
		}
		defer gate.leave()
	}
	// Choose once, before any attempt. Each crossing of 100 gives the
	// canary one request, spread evenly over the primary's turns.
	rt, next := &matched.pool, &r.next
	if t := matched.turns; t != nil {
		next = &t.primary
		if len(matched.canary.backends) > 0 && t.weight.Add(matched.percent)%100 < matched.percent {
			rt, next = matched.canary, &t.canary
		}
	}
	var meter *canaryMeter
	if rt == matched.canary {
		meter = matched.meter
	}
	if rt.broken != "" {
		if meter != nil {
			meter.record(true, 0)
		}
		http.Error(w, rt.service+" can't be reached: its route's TLS isn't set up.", http.StatusServiceUnavailable)
		return
	}
	if len(rt.backends) == 0 {
		http.Error(w, rt.service+" is down.", http.StatusServiceUnavailable)
		return
	}
	// Single-service routes can also retry a failed dial with a small
	// buffered body (a log or metrics push). Never replay a stream.
	bodiless := req.Body == nil || req.Body == http.NoBody || req.ContentLength == 0
	var body []byte
	if !matched.grpc && !bodiless && req.ContentLength > 0 && req.ContentLength <= maxReplay {
		b, err := io.ReadAll(io.LimitReader(req.Body, req.ContentLength))
		req.Body.Close()
		if err != nil {
			http.Error(w, "reading the request: "+err.Error(), http.StatusBadRequest)
			return
		}
		if int64(len(b)) != req.ContentLength {
			http.Error(w, "the request's body ended early.", http.StatusBadRequest)
			return
		}
		body = b
	}
	// Record once per selected canary request, not per attempt. Finish at
	// headers even for a response that streams indefinitely.
	var started time.Time
	if meter != nil {
		started = time.Now()
		client := req.Context()
		defer func() {
			if meter != nil && client.Err() == nil {
				meter.record(true, time.Since(started))
			}
		}()
	}
	repeatable := bodiless && (req.Method == http.MethodGet || req.Method == http.MethodHead || req.Method == http.MethodOptions)
	retry := repeatable || (!matched.grpc && matched.canary == nil && (bodiless || body != nil))
	transport := rt.rt
	if t, ok := transport.(*http.Transport); ok && (matched.grpc || matched.canary != nil) && !repeatable {
		write := &singleWrite{transport: t}
		defer write.close() // after the proxy finishes streaming the response
		transport = write
	}
	// A single timer spans retries. Stop it at the final headers so a
	// long-lived response can keep using the request context.
	var timer *time.Timer
	var expires time.Time
	if matched.timeout > 0 {
		ctx, cancel := context.WithCancelCause(req.Context())
		defer cancel(nil)
		req = req.WithContext(ctx)
		expires = time.Now().Add(matched.timeout)
		timer = time.AfterFunc(matched.timeout, func() { cancel(errBackendTimeout) })
		defer timer.Stop()
	}
	deadline := time.Now().Add(r.cfg.TryFor)
	start := next.Add(1)
	attempt, waited := 0, false
	for {
		// Check again after buffering a slow request or backing off.
		if !matched.previewUntil.IsZero() && !time.Now().Before(matched.previewUntil) {
			http.Error(w, "Preview expired.", http.StatusGone)
			return
		}
		if timer != nil && !time.Now().Before(expires) {
			http.Error(w, "Backend timed out.", http.StatusGatewayTimeout)
			return
		}
		hostPort, trial, skipped := rt.pick(start + uint64(attempt))
		if hostPort == "" {
			http.Error(w, rt.service+" has no available backend.", http.StatusServiceUnavailable)
			return
		}
		attempt += skipped
		if attempt >= len(rt.backends) && !waited {
			// A different request can trip the selected backend during
			// backoff. Don't reserve a probe while we're waiting.
			trial.finish(req.Context(), inconclusive)
			select {
			case <-req.Context().Done():
				if context.Cause(req.Context()) == errBackendTimeout {
					http.Error(w, "Backend timed out.", http.StatusGatewayTimeout)
				}
				return
			case <-time.After(250 * time.Millisecond):
				waited = true
				continue
			}
		}
		target := &url.URL{Scheme: rt.scheme, Host: hostPort}
		if body != nil {
			req.Body = io.NopCloser(bytes.NewReader(body))
		}
		failed := false
		proxy := &httputil.ReverseProxy{
			BufferPool: copyBufs{},
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(target)
				pr.Out.Host = req.Host
				if matched.grpc {
					pr.Out.Header.Set("Te", "trailers")
				}
				pr.SetXForwarded()
			},
			Transport:     transport,
			FlushInterval: -1,
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
				if err == errBackendTimeout || timer != nil && !time.Now().Before(expires) {
					trial.transportError(req.Context(), repeatable)
					http.Error(w, "Backend timed out.", http.StatusGatewayTimeout)
					return
				}
				var ne net.Error
				var oe *net.OpError
				dialed := (errors.As(err, &oe) && oe.Op == "dial") || strings.Contains(err.Error(), "connection refused")
				dial := dialed || (repeatable && errors.As(err, &ne))
				trial.transportError(req.Context(), dial)
				if retry && dial && req.Context().Err() == nil && time.Now().Before(deadline) {
					failed = true
					return
				}
				if matched.canary != nil {
					// A transport error can include the URL and its credentials.
					r.cfg.Logf("ingress: route %s via %s (%s): %T", matched.name, rt.service, target.Host, err)
				} else {
					r.cfg.Logf("ingress: %s via %s: %v", host, target.Host, err)
				}
				http.Error(w, rt.service+" didn't answer.", http.StatusBadGateway)
			},
		}
		if timer != nil || trial.c != nil || meter != nil {
			proxy.ModifyResponse = func(res *http.Response) error {
				if timer != nil && (!timer.Stop() || !time.Now().Before(expires)) {
					return errBackendTimeout
				}
				result := backendOK
				if res.StatusCode >= 500 {
					result = backendFailed
				}
				if meter != nil {
					meter.record(result == backendFailed, time.Since(started))
					meter = nil
				}
				trial.finish(req.Context(), result)
				return nil
			}
		}
		func() {
			// Release a probe even if the transport panics. Normally the
			// error handler or the response headers already finished it.
			if trial.c != nil {
				defer trial.finish(req.Context(), inconclusive)
			}
			proxy.ServeHTTP(w, req)
		}()
		if !failed {
			return
		}
		attempt++
		waited = false
	}
}
