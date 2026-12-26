package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"time"
)

// keyPair is a node's certificate and key, read again when the
// certificate's file changes, so a renewed one needs no restart.
type keyPair struct {
	cert, key string

	mu   sync.Mutex
	file os.FileInfo
	pair *tls.Certificate
}

func (k *keyPair) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	st, err := os.Stat(k.cert)
	if err == nil && k.pair != nil && os.SameFile(st, k.file) && st.ModTime().Equal(k.file.ModTime()) && st.Size() == k.file.Size() {
		return k.pair, nil
	}
	if err == nil {
		var pair tls.Certificate
		if pair, err = tls.LoadX509KeyPair(k.cert, k.key); err == nil {
			k.pair, k.file = &pair, st
			return k.pair, nil
		}
	}
	// Half written, or gone: the one it had serves until the new one reads.
	if k.pair != nil {
		return k.pair, nil
	}
	return nil, err
}

// server is the TLS side of this agent's listeners. Go's defaults are
// left alone: TLS 1.2 and up, and the key exchange it prefers.
func (t *TLS) server() (*tls.Config, error) {
	return serverTLS(t.Cert, t.Key)
}

func (f IngressTLS) server() (*tls.Config, error) {
	if f == (IngressTLS{}) {
		return nil, nil
	}
	return serverTLS(f.Cert, f.Key)
}

func serverTLS(cert, key string) (*tls.Config, error) {
	k := &keyPair{cert: cert, key: key}
	if _, err := k.get(nil); err != nil {
		return nil, fmt.Errorf("tls: %w", err)
	}
	return &tls.Config{GetCertificate: k.get}, nil
}

// certEnds is when the certificate tc answers with ends: the renewed
// one's end once it's there.
func certEnds(tc *tls.Config) time.Time {
	c, err := tc.GetCertificate(nil)
	if err != nil || c.Leaf == nil {
		return time.Time{}
	}
	return c.Leaf.NotAfter
}

// client is the TLS side of what this agent dials: only the cluster's CA
// signs a server it talks to.
func (t *TLS) client() (*tls.Config, error) {
	pem, err := os.ReadFile(t.CA)
	if err != nil {
		return nil, fmt.Errorf("tls: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("tls: %s: no certificates", t.CA)
	}
	return &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}, nil
}

// serve runs s on ln: in TLS with tc, in TLS and in the clear when plain
// is set too, in the clear with neither.
func serve(s *http.Server, ln net.Listener, tc *tls.Config, plain bool) error {
	switch {
	case tc == nil:
		return s.Serve(ln)
	case plain:
		tc = tc.Clone()
		tc.NextProtos = []string{"http/1.1"}
		return s.Serve(&mixedListener{ln, tc})
	}
	s.TLSConfig = tc
	return s.ServeTLS(ln, "", "")
}

// mixedListener takes TLS and plain HTTP on one port, for the time a
// running cluster switches to TLS a node at a time.
type mixedListener struct {
	net.Listener
	tc *tls.Config
}

func (l *mixedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &mixedConn{Conn: c, tc: l.tc}, nil
}

// mixedConn is TLS when the client's first byte starts a TLS handshake
// (0x16, which no HTTP request starts with) and what it was otherwise. It
// finds out at the first read, so a client that sends nothing holds up
// nobody but itself, and the server's own timeouts cover it.
type mixedConn struct {
	net.Conn
	tc *tls.Config

	once sync.Once
	rw   net.Conn
	err  error
}

func (c *mixedConn) pick() (net.Conn, error) {
	c.once.Do(func() {
		var first [1]byte
		if _, err := io.ReadFull(c.Conn, first[:]); err != nil {
			c.err = err
			return
		}
		c.rw = &prefixConn{Conn: c.Conn, first: first[:]}
		if first[0] == 0x16 {
			c.rw = tls.Server(c.rw, c.tc)
		}
	})
	return c.rw, c.err
}

func (c *mixedConn) Read(p []byte) (int, error) {
	rw, err := c.pick()
	if err != nil {
		return 0, err
	}
	return rw.Read(p)
}

func (c *mixedConn) Write(p []byte) (int, error) {
	rw, err := c.pick()
	if err != nil {
		return 0, err
	}
	return rw.Write(p)
}

// prefixConn gives back the byte that was read to tell what the client
// speaks.
type prefixConn struct {
	net.Conn
	first []byte
}

func (c *prefixConn) Read(p []byte) (int, error) {
	if len(c.first) > 0 && len(p) > 0 {
		n := copy(p, c.first)
		c.first = c.first[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

// handshakeTimeout is how long a server has to answer a TLS handshake,
// the transport's own default.
var handshakeTimeout = 10 * time.Second

// dialer is how the agent's client connects.
type dialer func(ctx context.Context, network, addr string) (net.Conn, error)

// orPlain dials in TLS and, when the other side answers a handshake with
// something that isn't TLS, again in the clear: a server that hasn't
// switched yet. Any other failure stays one, a certificate the CA didn't
// sign above all.
func orPlain(dial dialer, tc *tls.Config) dialer {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			host = addr
		}
		cfg := tc.Clone()
		cfg.ServerName = host
		cfg.NextProtos = []string{"http/1.1"}
		tconn := tls.Client(c, cfg)
		// The transport's own limit on a handshake doesn't cover a dial
		// that is given to it, and its dials outlive the requests they
		// were for: without one here every call to a server that takes
		// connections and says nothing leaves a connection behind.
		hctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
		err = tconn.HandshakeContext(hctx)
		cancel()
		if err == nil {
			return tconn, nil
		}
		c.Close()
		var notTLS tls.RecordHeaderError
		if !errors.As(err, &notTLS) {
			return nil, err
		}
		return dial(ctx, network, addr)
	}
}

// transport is the agents' HTTP transport over dial.
func (c *Config) transport(dial dialer) (*http.Transport, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 16
	if dial != nil {
		tr.DialContext = dial
	} else {
		dial = tr.DialContext
	}
	if c.TLS == nil {
		return tr, nil
	}
	tc, err := c.TLS.client()
	if err != nil {
		return nil, err
	}
	tr.TLSClientConfig = tc
	// HTTP/1.1 between agents, as without TLS: a call has a connection to
	// itself. HTTP/2 puts every call to a server on one, and when that
	// server loses power they all wait on it, the next ones too, until
	// TCP gives it up minutes later; Raft's calls can't.
	tr.ForceAttemptHTTP2 = false
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetHTTP1(true)
	if c.TLS.Plain {
		tr.DialTLSContext = orPlain(dial, tc)
	}
	return tr, nil
}
