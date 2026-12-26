package agent

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/pki"
	"github.com/zoctl/nothing/internal/raft"
)

// pipes is a listener in memory: no test opens a port.
type pipes struct {
	conns chan net.Conn
	done  chan struct{}
}

func newPipes() *pipes { return &pipes{conns: make(chan net.Conn), done: make(chan struct{})} }

func (p *pipes) Accept() (net.Conn, error) {
	select {
	case c := <-p.conns:
		return c, nil
	case <-p.done:
		return nil, net.ErrClosed
	}
}
func (p *pipes) Close() error   { close(p.done); return nil }
func (p *pipes) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(10, 0, 0, 11), Port: 4650} }

// buffered is a connection in memory whose writes don't wait for the
// other side's reads, like TCP's: a handshake that fails has both sides
// writing at once.
func buffered() (net.Conn, net.Conn) {
	a, am := net.Pipe()
	bm, b := net.Pipe()
	pump := func(from, to net.Conn) {
		q := make(chan []byte, 4096)
		go func() {
			defer close(q)
			for {
				buf := make([]byte, 32<<10)
				n, err := from.Read(buf)
				if n > 0 {
					q <- buf[:n]
				}
				if err != nil {
					return
				}
			}
		}()
		go func() {
			for b := range q {
				if _, err := to.Write(b); err != nil {
					break
				}
			}
			to.Close()
			for range q {
			}
		}()
	}
	pump(am, bm)
	pump(bm, am)
	return a, b
}

func (p *pipes) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	a, b := buffered()
	select {
	case p.conns <- b:
		return a, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.done:
		return nil, errors.New("connection refused")
	}
}

type testCA struct{ cert, key []byte }

func newCA(t *testing.T) *testCA {
	t.Helper()
	cert, key, err := pki.NewCA("test", 30)
	if err != nil {
		t.Fatal(err)
	}
	return &testCA{cert, key}
}

// node is the files of a node under the CA, as its config names them.
func (ca *testCA) node(t *testing.T, names ...string) *TLS {
	t.Helper()
	dir := t.TempDir()
	out := &TLS{CA: filepath.Join(dir, "ca.pem"), Cert: filepath.Join(dir, "cert.pem"), Key: filepath.Join(dir, "key.pem")}
	ca.issue(t, out, names...)
	return out
}

func (ca *testCA) issue(t *testing.T, to *TLS, names ...string) {
	t.Helper()
	key, err := pki.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	req, err := pki.NewRequest(key, names)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := pki.Sign(ca.cert, ca.key, req, 20)
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{to.CA: ca.cert, to.Cert: cert, to.Key: key} {
		if err := os.WriteFile(name, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// listen serves as an agent with that tls block would, and counts what
// got as far as a request.
func listen(t *testing.T, cfg *TLS) (*pipes, *atomic.Int64) {
	t.Helper()
	var served atomic.Int64
	p := newPipes()
	s := &http.Server{ReadHeaderTimeout: 5 * time.Second, ErrorLog: log.New(io.Discard, "", 0), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served.Add(1)
		io.WriteString(w, "ok")
	})}
	var tc *tls.Config
	plain := false
	if cfg != nil {
		var err error
		if tc, err = cfg.server(); err != nil {
			t.Fatal(err)
		}
		plain = cfg.Plain
	}
	go serve(s, p, tc, plain)
	t.Cleanup(func() { s.Close() })
	return p, &served
}

// get asks the server behind p as an agent with that tls block would.
func get(t *testing.T, cfg *TLS, p *pipes, scheme string) (*http.Response, error) {
	t.Helper()
	tr, err := (&Config{TLS: cfg}).transport(p.dial)
	if err != nil {
		t.Fatal(err)
	}
	defer tr.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, scheme+"://10.0.0.11:4650/v1/x", nil)
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(b) != "ok" {
		return nil, fmt.Errorf("%s: %s", resp.Status, b)
	}
	return resp, nil
}

// Between two agents with the cluster's certificates it's TLS 1.3 with
// Go's own choice of key exchange, the hybrid post-quantum one, over
// HTTP/1.1 like without TLS.
func TestAgentsSpeakTLS(t *testing.T) {
	ca := newCA(t)
	cfg := ca.node(t, "node1", "10.0.0.11")
	p, served := listen(t, cfg)
	resp, err := get(t, cfg, p, "https")
	if err != nil {
		t.Fatal(err)
	}
	if resp.TLS == nil || resp.TLS.Version != tls.VersionTLS13 || resp.TLS.CurveID != tls.X25519MLKEM768 {
		t.Fatalf("connection %+v, want TLS 1.3 with X25519MLKEM768", resp.TLS)
	}
	if resp.ProtoMajor != 1 {
		t.Fatalf("%s between agents, want HTTP/1.1", resp.Proto)
	}
	// Nothing in the clear, either way.
	if _, err := get(t, nil, p, "http"); err == nil {
		t.Fatal("a server with TLS answered plain HTTP")
	}
	plainSrv, plainServed := listen(t, nil)
	if _, err := get(t, cfg, plainSrv, "https"); err == nil || plainServed.Load() != 0 {
		t.Fatalf("an agent with TLS spoke to a server without it: %v, %d requests", err, plainServed.Load())
	}
	if served.Load() != 1 {
		t.Fatalf("%d requests served, want the one", served.Load())
	}
}

// A certificate for another name, or from another CA, is no server of
// this cluster's.
func TestAgentChecksTheServer(t *testing.T) {
	ca := newCA(t)
	cfg := ca.node(t, "node1", "10.0.0.11")
	for name, other := range map[string]*TLS{
		"another name": ca.node(t, "node2", "10.0.0.12"),
		"another CA":   newCA(t).node(t, "node1", "10.0.0.11"),
	} {
		for _, plain := range []bool{false, true} {
			other.Plain, cfg.Plain = plain, plain
			p, served := listen(t, other)
			_, err := get(t, cfg, p, "https")
			if err == nil || served.Load() != 0 {
				t.Fatalf("%s (plain %v): %v, %d requests served", name, plain, err, served.Load())
			}
			if !strings.Contains(err.Error(), "certificate") {
				t.Fatalf("%s (plain %v): %v, want what's wrong with the certificate", name, plain, err)
			}
		}
	}
}

// With tls.plain a cluster switches one node at a time: such a node
// answers both, and speaks TLS to every server that does and plain HTTP
// to one that hasn't switched.
func TestPlainWhileSwitching(t *testing.T) {
	ca := newCA(t)
	strict := ca.node(t, "node1", "10.0.0.11")
	both := *strict
	both.Plain = true

	old, _ := listen(t, nil)
	mixed, _ := listen(t, &both)
	done, _ := listen(t, strict)
	for _, c := range []struct {
		name   string
		client *TLS
		scheme string
		server *pipes
		tls    bool
	}{
		{"one that hasn't switched asks one that's switching", nil, "http", mixed, false},
		{"one that's switching asks one that hasn't", &both, "https", old, false},
		{"one that's switching asks another", &both, "https", mixed, true},
		{"one that's switching asks one that's done", &both, "https", done, true},
		{"one that's done asks one that's switching", strict, "https", mixed, true},
	} {
		resp, err := get(t, c.client, c.server, c.scheme)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if (resp.TLS != nil) != c.tls {
			t.Fatalf("%s: TLS %v, want %v", c.name, resp.TLS != nil, c.tls)
		}
		if c.tls && resp.TLS.CurveID != tls.X25519MLKEM768 {
			t.Fatalf("%s: key exchange %v", c.name, resp.TLS.CurveID)
		}
	}
}

func TestIngressTLS(t *testing.T) {
	const base = "advertise: a:1\nservers: [a:1]\ntoken: x\n"
	for _, bad := range []string{
		"ingress: {tls: null}", "ingress: {tls: {}}", "ingress: {tls: {cert: /c}}",
		"ingress: {tls: {cert: /c, key: k}}", "ingress: {tls: {cert: /c, key: /c}}",
		"ingress: {tls: {cert: /c, key: /k, plain: true}}",
		"ingress: {h2c: true, tls: {cert: /c, key: /k}}", "dns: {tls: {cert: /c, key: /k}}",
	} {
		if _, err := Parse([]byte(base + bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	if tc, err := (IngressTLS{}).server(); err != nil || tc != nil {
		t.Fatal("default listener changed")
	}
	ca := newCA(t)
	files := ca.node(t, "web.example.com")
	cfg, err := Parse([]byte(base + fmt.Sprintf("ingress: {tls: {cert: %q, key: %q}}", files.Cert, files.Key)))
	if err != nil {
		t.Fatal(err)
	}
	tc, err := cfg.Ingress.TLS.server()
	if err != nil || tc == nil || cfg.TLS != nil {
		t.Fatalf("independent ingress TLS: %v", err)
	}
	p := newPipes()
	var plain atomic.Bool
	srv := cfg.Ingress.ingressServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil {
			plain.Store(true)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	srv.ErrorLog = log.New(io.Discard, "", 0)
	go serve(srv, p, tc, false)
	defer srv.Close()
	if _, err := get(t, nil, p, "http"); err == nil || plain.Load() {
		t.Fatal("served plaintext")
	}
	client, err := files.client()
	if err != nil {
		t.Fatal(err)
	}
	serial := func() string {
		t.Helper()
		tr := &http.Transport{DialContext: p.dial, TLSClientConfig: client.Clone(), ForceAttemptHTTP2: true}
		defer tr.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		req, _ := http.NewRequestWithContext(ctx, "GET", "https://web.example.com/", nil)
		res, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 204 || res.ProtoMajor != 2 {
			t.Fatalf("%s %s", res.Proto, res.Status)
		}
		return res.TLS.PeerCertificates[0].SerialNumber.String()
	}
	first := serial()
	next := ca.node(t, "web.example.com")
	if err := os.Rename(next.Key, files.Key); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.Ingress.TLS.server(); err == nil {
		t.Fatal("started with mismatched key")
	}
	if serial() != first {
		t.Fatal("lost last good pair during renewal")
	}
	if err := os.Rename(next.Cert, files.Cert); err != nil {
		t.Fatal(err)
	}
	if serial() == first {
		t.Fatal("still serving old certificate")
	}
}

// A renewed certificate is served from the next connection on.
func TestRenewedCertificateIsServed(t *testing.T) {
	ca := newCA(t)
	cfg := ca.node(t, "node1", "10.0.0.11")
	p, _ := listen(t, cfg)
	first, err := get(t, cfg, p, "https")
	if err != nil {
		t.Fatal(err)
	}
	ca.issue(t, cfg, "node1", "10.0.0.11")
	later := time.Now().Add(time.Second)
	os.Chtimes(cfg.Cert, later, later)
	second, err := get(t, cfg, p, "https")
	if err != nil {
		t.Fatal(err)
	}
	a, b := first.TLS.PeerCertificates[0], second.TLS.PeerCertificates[0]
	if a.SerialNumber.Cmp(b.SerialNumber) == 0 {
		t.Fatal("the old certificate is still served")
	}
	// Its end is what the metrics say.
	tc, err := cfg.server()
	if err != nil {
		t.Fatal(err)
	}
	if end := certEnds(tc); !end.Equal(b.NotAfter) || time.Until(end) < 19*24*time.Hour {
		t.Fatalf("the certificate ends %v, said %v", b.NotAfter, end)
	}
	// One that doesn't read leaves the last good one serving.
	os.WriteFile(cfg.Cert, []byte("half"), 0o600)
	third, err := get(t, cfg, p, "https")
	if err != nil {
		t.Fatal(err)
	}
	if third.TLS.PeerCertificates[0].SerialNumber.Cmp(b.SerialNumber) != 0 {
		t.Fatal("a broken certificate file changed what's served")
	}
}

// Some filesystems give two successive writes the same timestamp. An
// atomic replacement must still be served even if its size matches too.
func TestRenewedCertificateSameMetadata(t *testing.T) {
	ca := newCA(t)
	cfg := ca.node(t, "node1")
	at := time.Unix(1234567890, 0)
	install := func(path string) {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(b, strings.Repeat("\n", 2048-len(b))...), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	install(cfg.Cert)
	tc, err := cfg.server()
	if err != nil {
		t.Fatal(err)
	}
	first, err := tc.GetCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}
	next := *cfg
	next.Cert += ".new"
	ca.issue(t, &next, "node1")
	install(next.Cert)
	if err := os.Rename(next.Cert, cfg.Cert); err != nil {
		t.Fatal(err)
	}
	second, err := tc.GetCertificate(nil)
	if err != nil || first == second {
		t.Fatalf("replacement not served: %v", err)
	}
}

func TestTLSConfig(t *testing.T) {
	tok := write(t, "token", "x")
	base := "advertise: a:1\nservers: [a:1]\ntokenFile: " + tok + "\n"
	if _, err := Parse([]byte(base + "tls: {ca: /c, cert: /c}")); err == nil || !strings.Contains(err.Error(), "tls needs ca, cert and key") {
		t.Fatalf("a tls block without a key: %v", err)
	}
	c, err := Parse([]byte(base + "tls: {ca: /c, cert: /c, key: /k, plain: true}"))
	if err != nil || !c.TLS.Plain || c.scheme() != "https" {
		t.Fatalf("%+v, %v", c, err)
	}
	if c, err := Parse([]byte(base + "tls: null")); err != nil || c.TLS != nil || c.scheme() != "http" {
		t.Fatalf("tls: null: %+v, %v", c, err)
	}
	if _, err := c.HTTPClient(); err == nil || !strings.Contains(err.Error(), "/c") {
		t.Fatalf("a CA that isn't there: %v", err)
	}
}

// A server that takes the connection and never answers is given up
// after the handshake's time, also when the call that wanted it has no
// end of its own.
func TestHandshakeIsGivenUp(t *testing.T) {
	defer func(d time.Duration) { handshakeTimeout = d }(handshakeTimeout)
	handshakeTimeout = 50 * time.Millisecond
	ca := newCA(t)
	for _, plain := range []bool{false, true} {
		cfg := ca.node(t, "node1", "10.0.0.11")
		cfg.Plain = plain
		closed := make(chan struct{})
		silent := func(ctx context.Context, _, _ string) (net.Conn, error) {
			a, b := buffered()
			go func() {
				io.Copy(io.Discard, b)
				close(closed)
			}()
			return a, nil
		}
		tr, err := (&Config{TLS: cfg}).transport(silent)
		if err != nil {
			t.Fatal(err)
		}
		tr.TLSHandshakeTimeout = handshakeTimeout
		req, _ := http.NewRequest(http.MethodGet, "https://10.0.0.11:4650/v1/x", nil)
		done := make(chan error, 1)
		go func() {
			_, err := tr.RoundTrip(req)
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("plain %v: an answer from a server that says nothing", plain)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("plain %v: still waiting on the handshake", plain)
		}
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatalf("plain %v: the connection is left open", plain)
		}
	}
}

// counted counts the connections a dialer makes.
func counted(dial dialer, n *atomic.Int64) dialer {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		n.Add(1)
		return dial(ctx, network, addr)
	}
}

// raftPeer answers Raft's appends as a server does, behind what an agent
// with that tls block listens with.
func raftPeer(t testing.TB, cfg *TLS) *pipes {
	t.Helper()
	p := newPipes()
	s := &http.Server{ReadHeaderTimeout: 5 * time.Second, ErrorLog: log.New(io.Discard, "", 0), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		// In pieces, so the answer's end comes after what the caller
		// decodes: a call that stops reading there loses the connection.
		io.WriteString(w, `{"term":1,"success":true}`)
		w.(http.Flusher).Flush()
		io.WriteString(w, "\n")
	})}
	var tc *tls.Config
	if cfg != nil {
		var err error
		if tc, err = cfg.server(); err != nil {
			t.Fatal(err)
		}
	}
	go serve(s, p, tc, cfg != nil && cfg.Plain)
	t.Cleanup(func() { s.Close() })
	return p
}

// Raft's calls to a server share a connection, so the handshake is paid
// once and not with every heartbeat: one connection for calls in turn
// over TLS, and two (the try in TLS, then the plain one) to a server that
// hasn't switched.
func TestRaftCallsShareAConnection(t *testing.T) {
	ca := newCA(t)
	strict := ca.node(t, "node1", "10.0.0.11")
	both := *strict
	both.Plain = true
	for _, c := range []struct {
		name   string
		client *TLS
		server *TLS
		dials  int64
	}{
		{"TLS", strict, strict, 1},
		{"switching, to one that has", &both, &both, 1},
		{"switching, to one that hasn't", &both, nil, 2},
	} {
		var dials atomic.Int64
		tr, err := (&Config{TLS: c.client}).transport(counted(raftPeer(t, c.server).dial, &dials))
		if err != nil {
			t.Fatal(err)
		}
		rt := &raft.HTTPTransport{Client: &http.Client{Transport: tr}, Scheme: "https", Token: "x"}
		for i := 0; i < 50; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			resp, err := rt.Append(ctx, "10.0.0.11:4650", &raft.AppendRequest{Term: 1})
			cancel()
			if err != nil || !resp.Success {
				t.Fatalf("%s: call %d: %+v, %v", c.name, i, resp, err)
			}
		}
		tr.CloseIdleConnections()
		if dials.Load() != c.dials {
			t.Errorf("%s: %d connections for 50 calls, want %d", c.name, dials.Load(), c.dials)
		}
	}
}

// One that connects to a port that takes both and says nothing holds up
// nobody else, and is dropped when the time for a request's head is up.
func TestSilentClientOnAPortThatTakesBoth(t *testing.T) {
	ca := newCA(t)
	cfg := ca.node(t, "node1", "10.0.0.11")
	cfg.Plain = true
	tc, err := cfg.server()
	if err != nil {
		t.Fatal(err)
	}
	p := newPipes()
	s := &http.Server{ReadHeaderTimeout: 100 * time.Millisecond, ErrorLog: log.New(io.Discard, "", 0),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })}
	go serve(s, p, tc, true)
	defer s.Close()
	silent, err := p.dial(context.Background(), "tcp", "")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	for _, scheme := range []string{"https", "http"} {
		client := cfg
		if scheme == "http" {
			client = nil
		}
		if _, err := get(t, client, p, scheme); err != nil {
			t.Fatalf("%s behind a silent connection: %v", scheme, err)
		}
	}
	silent.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := silent.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("the silent connection: %v, want it closed", err)
	}
}

// What a call costs Raft over TLS: next to nothing on the connection it
// has, a handshake on a new one.
func BenchmarkRaftCall(b *testing.B) {
	ca := &testCA{}
	var err error
	if ca.cert, ca.key, err = pki.NewCA("test", 30); err != nil {
		b.Fatal(err)
	}
	dir := b.TempDir()
	cfg := &TLS{CA: filepath.Join(dir, "ca.pem"), Cert: filepath.Join(dir, "cert.pem"), Key: filepath.Join(dir, "key.pem")}
	key, _ := pki.NewKey()
	req, _ := pki.NewRequest(key, []string{"10.0.0.11"})
	cert, err := pki.Sign(ca.cert, ca.key, req, 20)
	if err != nil {
		b.Fatal(err)
	}
	os.WriteFile(cfg.CA, ca.cert, 0o600)
	os.WriteFile(cfg.Cert, cert, 0o600)
	os.WriteFile(cfg.Key, key, 0o600)
	both := *cfg
	both.Plain = true
	for _, c := range []struct {
		name           string
		client, server *TLS
		fresh          bool
	}{
		{"plain", nil, nil, false},
		{"tls", cfg, cfg, false},
		{"plain-new-connection", nil, nil, true},
		{"tls-new-connection", cfg, cfg, true},
		{"switching-new-connection-to-plain", &both, nil, true},
	} {
		b.Run(c.name, func(b *testing.B) {
			conf := &Config{TLS: c.client}
			tr, err := conf.transport(raftPeer(b, c.server).dial)
			if err != nil {
				b.Fatal(err)
			}
			tr.DisableKeepAlives = c.fresh
			defer tr.CloseIdleConnections()
			rt := &raft.HTTPTransport{Client: &http.Client{Transport: tr}, Scheme: conf.scheme(), Token: "x"}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := rt.Append(context.Background(), "10.0.0.11:4650", &raft.AppendRequest{Term: 1}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
