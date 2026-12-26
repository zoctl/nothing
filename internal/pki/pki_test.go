package pki

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"strings"
	"testing"
	"time"
)

func node(t *testing.T, ca, caKey []byte, days int, names ...string) (cert, key []byte) {
	t.Helper()
	key, err := NewKey()
	if err != nil {
		t.Fatal(err)
	}
	req, err := NewRequest(key, names)
	if err != nil {
		t.Fatal(err)
	}
	if cert, err = Sign(ca, caKey, req, days); err != nil {
		t.Fatal(err)
	}
	return cert, key
}

// A node's certificate is good for each of its names and addresses under
// its CA, for a server, and for nothing it didn't ask for.
func TestSignedCertificateServesItsNames(t *testing.T) {
	ca, caKey, err := NewCA("test", 3650)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"node1", "node1.example.com", "10.0.0.11", "fd00::11", "localhost", "127.0.0.1"}
	cert, key := node(t, ca, caKey, 365, names...)
	if err := Check(ca, cert, key, names, 300); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"node2", "10.0.0.12"} {
		if err := Check(ca, cert, key, []string{n}, 0); err == nil {
			t.Fatalf("the certificate is good for %s, which it never asked for", n)
		}
	}
	if err := Check(ca, cert, key, names, 366); err == nil || !strings.Contains(err.Error(), "within 366 days") {
		t.Fatalf("a certificate for 365 days, checked for 366: %v", err)
	}
	other, _ := NewKey()
	if err := Check(ca, cert, other, names, 0); err == nil {
		t.Fatal("the certificate passes with another key")
	}
	ca2, _, _ := NewCA("other", 3650)
	if err := Check(ca2, cert, key, names, 0); err == nil {
		t.Fatal("the certificate passes under another CA")
	}

	c, _ := parseCert(cert)
	if c.IsCA || c.KeyUsage&x509.KeyUsageCertSign != 0 {
		t.Fatal("a node's certificate can sign others")
	}
	if len(c.ExtKeyUsage) != 1 || c.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth {
		t.Fatalf("usages %v, want a server's", c.ExtKeyUsage)
	}
	if c.PublicKeyAlgorithm != x509.ECDSA {
		t.Fatalf("key algorithm %v", c.PublicKeyAlgorithm)
	}
}

func TestRenewalValidity(t *testing.T) {
	start := time.Now()
	t.Cleanup(func() { now = time.Now })
	now = func() time.Time { return start }
	ca, signer, _ := NewCA("test", 365)
	cert, key := node(t, ca, signer, 10, "n1", "10.0.0.11")
	r, err := NewRenewal(ca, key, []string{"n1", "10.0.0.11"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Check(cert); err != nil {
		t.Fatal(err)
	}
	for _, offset := range []time.Duration{-day, 11 * day} {
		now = func() time.Time { return start.Add(offset) }
		if _, err := r.Check(cert); err == nil {
			t.Fatal("accepted outside validity")
		}
	}
}

// A handshake with it, Go's defaults on both sides, is TLS 1.3 with the
// hybrid post-quantum key exchange.
func TestHandshake(t *testing.T) {
	ca, caKey, _ := NewCA("test", 3650)
	cert, key := node(t, ca, caKey, 365, "node1", "10.0.0.11")
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	for _, name := range []string{"node1", "10.0.0.11"} {
		a, b := net.Pipe()
		srv := tls.Server(b, &tls.Config{Certificates: []tls.Certificate{pair}})
		go func() { srv.Handshake(); b.Close() }()
		cl := tls.Client(a, &tls.Config{RootCAs: pool, ServerName: name})
		a.SetDeadline(time.Now().Add(5 * time.Second))
		if err := cl.Handshake(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		st := cl.ConnectionState()
		if st.Version != tls.VersionTLS13 || st.CurveID != tls.X25519MLKEM768 {
			t.Fatalf("%s: version %x with key exchange %v, want TLS 1.3 with X25519MLKEM768", name, st.Version, st.CurveID)
		}
		a.Close()
	}
}

func TestSignRefuses(t *testing.T) {
	ca, caKey, _ := NewCA("test", 10)
	key, _ := NewKey()
	req, _ := NewRequest(key, []string{"node1"})
	_, otherKey, _ := NewCA("other", 10)
	if _, err := Sign(ca, otherKey, req, 5); err == nil || !strings.Contains(err.Error(), "not this CA's key") {
		t.Fatalf("signed with another CA's key: %v", err)
	}
	if _, err := Sign(ca, caKey, []byte("no"), 5); err == nil {
		t.Fatal("signed something that isn't a request")
	}
	// Never past the CA's own end.
	cert, err := Sign(ca, caKey, req, 365)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := parseCert(cert)
	a, _ := parseCert(ca)
	if c.NotAfter.After(a.NotAfter) {
		t.Fatalf("the certificate ends %v, after its CA's %v", c.NotAfter, a.NotAfter)
	}
	for _, names := range [][]string{nil, {""}, {"a b"}, {"http://x"}} {
		if _, err := NewRequest(key, names); err == nil {
			t.Fatalf("a request for %q", names)
		}
	}
	// A CA can't make another.
	if !a.MaxPathLenZero || a.MaxPathLen != 0 {
		t.Fatal("the CA may sign CAs")
	}
}
