package acme

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/testpipe"
)

const host = "web.example.com"
const base = "https://ca.example.com"
const token = "AAAAAAAAAAAAAAAAAAAAAA"

type authority struct {
	t                             *testing.T
	ingress                       *testpipe.Listener
	issuer                        *x509.Certificate
	signer                        *ecdsa.PrivateKey
	account                       *ecdsa.PublicKey
	jwk, chain                    []byte
	nonce                         int
	validated, retried, wrongName bool
	orders                        int
}

func decode(t *testing.T, s string) []byte {
	t.Helper()
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (a *authority) verify(r *http.Request) string {
	t := a.t
	var j struct{ Protected, Payload, Signature string }
	var p struct {
		KID, URL, Nonce, Alg string
		JWK                  json.RawMessage
	}
	if r.Method != "POST" || r.Header.Get("Content-Type") != "application/jose+json" || json.NewDecoder(r.Body).Decode(&j) != nil || json.Unmarshal(decode(t, j.Protected), &p) != nil || p.Alg != "ES256" || p.URL != r.URL.String() || p.Nonce != fmt.Sprint(a.nonce) {
		t.Fatal("invalid JWS header", r.URL.Path)
	}
	if r.URL.Path == "/account" {
		var k struct{ X, Y, Kty, Crv string }
		if p.KID != "" || json.Unmarshal(p.JWK, &k) != nil || k.Kty != "EC" || k.Crv != "P-256" {
			t.Fatal("account jwk")
		}
		pub, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), append(append([]byte{4}, decode(t, k.X)...), decode(t, k.Y)...))
		if err != nil {
			t.Fatal(err)
		}
		if a.account != nil && !a.account.Equal(pub) {
			t.Fatal("account changed")
		}
		a.account = pub
		a.jwk = p.JWK
	} else if p.KID != base+"/id" || p.JWK != nil {
		t.Fatal("missing account id")
	}
	sig := decode(t, j.Signature)
	if len(sig) != 64 || !ecdsa.Verify(a.account, digest([]byte(j.Protected+"."+j.Payload)), new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		t.Fatal("bad JWS signature")
	}
	return string(decode(t, j.Payload))
}

func (a *authority) handshake(name, proto string, ok bool) *x509.Certificate {
	t := a.t
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	conn, err := a.ingress.DialContext(ctx, "tcp", host+":443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	roots := x509.NewCertPool()
	roots.AddCert(a.issuer)
	// A challenge is self-signed with an unknown critical extension. Check it separately.
	client := tls.Client(conn, &tls.Config{ServerName: name, NextProtos: []string{proto}, InsecureSkipVerify: proto == protocol, RootCAs: roots})
	if err = client.HandshakeContext(ctx); (err == nil) != ok {
		t.Fatalf("%s %s: %v", name, proto, err)
	}
	if !ok {
		return nil
	}
	state := client.ConnectionState()
	if state.NegotiatedProtocol != proto {
		t.Fatal("ALPN", state.NegotiatedProtocol)
	}
	return state.PeerCertificates[0]
}

func (a *authority) RoundTrip(r *http.Request) (*http.Response, error) {
	t := a.t
	if r.Header.Get("Authorization") != "" || r.URL.Host != "ca.example.com" {
		t.Fatal("unexpected credential or origin")
	}
	w := httptest.NewRecorder()
	payload := ""
	if r.URL.Path != "/directory" && r.URL.Path != "/nonce" {
		payload = a.verify(r)
	}
	if r.URL.Path != "/directory" {
		a.nonce++
		w.Header().Set("Replay-Nonce", fmt.Sprint(a.nonce))
	}
	w.Header().Set("Retry-After", "1")
	switch r.URL.Path {
	case "/directory":
		if r.Method != "GET" {
			t.Fatal(r.Method)
		}
		fmt.Fprintf(w, `{"newAccount":"%[1]s/account","newOrder":"%[1]s/new","newNonce":"%[1]s/nonce"}`, base)
	case "/nonce":
		if r.Method != "HEAD" {
			t.Fatal(r.Method)
		}
		w.WriteHeader(204)
	case "/account":
		if payload != `{"termsOfServiceAgreed":true}` {
			t.Fatal("terms")
		}
		if !a.retried {
			a.retried = true
			w.WriteHeader(400)
			io.WriteString(w, `{"type":"urn:ietf:params:acme:error:badNonce"}`)
			break
		}
		w.Header().Set("Location", base+"/id")
		io.WriteString(w, `{"status":"valid"}`)
	case "/new":
		a.orders++
		if payload != `{"identifiers":[{"type":"dns","value":"web.example.com"}]}` {
			t.Fatal("unexpected order")
		}
		w.Header().Set("Location", base+"/order")
		w.WriteHeader(201)
		if !a.validated {
			fmt.Fprintf(w, `{"status":"pending","authorizations":["%s/auth"]}`, base)
			break
		}
		fallthrough
	case "/order":
		if a.orders == 1 && a.chain != nil {
			fmt.Fprintf(w, `{"status":"valid","certificate":"%s/cert"}`, base)
			break
		}
		fmt.Fprintf(w, `{"status":"ready","finalize":"%s/finalize"}`, base)
	case "/auth":
		if payload != "" {
			t.Fatal("not POST-as-GET")
		}
		status := "pending"
		if a.validated {
			status = "valid"
		}
		fmt.Fprintf(w, `{"identifier":{"type":"dns","value":"%s"},"status":"%s","challenges":[{"type":"tls-alpn-01","token":"%s","url":"%s/prove"}]}`, host, status, token, base)
	case "/prove":
		if payload != "{}" {
			t.Fatal("challenge acknowledgement")
		}
		a.handshake(host, "h2", false)
		a.handshake("other.example.com", protocol, false)
		cert := a.handshake(host, protocol, true)
		if len(cert.DNSNames) != 1 || cert.DNSNames[0] != host || cert.CheckSignature(cert.SignatureAlgorithm, cert.RawTBSCertificate, cert.Signature) != nil {
			t.Fatal("invalid challenge certificate")
		}
		want, _ := asn1.Marshal(digest([]byte(token + "." + encode(digest(a.jwk)))))
		for _, ext := range cert.Extensions {
			if ext.Id.String() == "1.3.6.1.5.5.7.1.31" && ext.Critical && bytes.Equal(ext.Value, want) {
				a.validated = true
			}
		}
		if !a.validated {
			t.Fatal("missing challenge proof")
		}
		io.WriteString(w, `{"status":"processing"}`)
	case "/finalize":
		var obj struct{ CSR string }
		if json.Unmarshal([]byte(payload), &obj) != nil {
			t.Fatal("no csr")
		}
		csr, err := x509.ParseCertificateRequest(decode(t, obj.CSR))
		if err != nil || csr.CheckSignature() != nil || len(csr.DNSNames) != 1 || csr.DNSNames[0] != host || a.account.Equal(csr.PublicKey) {
			t.Fatal("invalid CSR")
		}
		if a.wrongName {
			csr.DNSNames[0] = "other.example.com"
		}
		leaf := &x509.Certificate{SerialNumber: big.NewInt(int64(a.orders)), DNSNames: csr.DNSNames, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Duration(24+a.orders) * time.Hour)}
		der, err := x509.CreateCertificate(rand.Reader, leaf, a.issuer, csr.PublicKey, a.signer)
		if err != nil {
			t.Fatal(err)
		}
		a.chain = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
		if a.orders == 1 {
			io.WriteString(w, `{"status":"processing"}`)
			break
		}
		fmt.Fprintf(w, `{"status":"valid","certificate":"%s/cert"}`, base)
	case "/cert":
		w.Write(a.chain)
	default:
		t.Fatal(r.URL.Path)
	}
	return w.Result(), nil
}

func TestIssueAndRenew(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Host: host, Directory: base + "/directory", StateDir: dir, Roots: filepath.Join(dir, "ca.pem"), AcceptTerms: true}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(72 * time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(cfg.Roots, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	a := &authority{t: t, ingress: testpipe.New(), issuer: ca, signer: key}
	m, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	m.transport = a
	if _, err = Open(cfg); err == nil {
		t.Fatal("second owner")
	}
	srv := &http.Server{TLSConfig: m.TLSConfig(), ErrorLog: log.New(io.Discard, "", 0)}
	go srv.ServeTLS(a.ingress, "", "")
	defer srv.Close()
	a.handshake(host, "h2", false)
	if err = m.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	a.handshake(host, protocol, false)
	a.handshake("other.example.com", "h2", false)
	first := a.handshake(host, "h2", true)
	if !a.validated || !a.retried {
		t.Fatal("no authorization")
	}
	if err = m.refresh(t.Context()); err != nil || a.orders != 1 {
		t.Fatal("reordered too early")
	}
	// Move into the renewal window without changing the certificate on disk.
	original := m.current.Load()
	near := *original
	leaf := *original.Leaf
	leaf.NotAfter = time.Now().Add(time.Second)
	near.Leaf = &leaf
	m.current.Store(&near)
	path := filepath.Join(dir, stateFile)
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	a.wrongName = true
	if err = m.refresh(t.Context()); err == nil || m.current.Load() != &near {
		t.Fatal("bad replacement accepted")
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(saved, got) {
		t.Fatal("bad chain replaced cache")
	}
	a.wrongName = false
	if err = m.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	second := a.handshake(host, "h2", true)
	if bytes.Equal(first.RawSubjectPublicKeyInfo, second.RawSubjectPublicKeyInfo) {
		t.Fatal("leaf key not rotated")
	}
	m.Close()
	reopened, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	m = reopened
	m.transport = a
	if err = m.refresh(t.Context()); err != nil || a.orders != 3 || !second.Equal(m.current.Load().Leaf) {
		t.Fatal("cache not reused")
	}
	m.Close()
	cfg.Host = "other.example.com"
	if _, err = Open(cfg); err == nil {
		t.Fatal("cache host mismatch")
	}
	cfg.Host = host
	if err = os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = Open(cfg); err == nil {
		t.Fatal("unsafe cache")
	}
}

func TestBoundaries(t *testing.T) {
	c := client{origin: base}
	for _, u := range []string{"http://ca.example.com", base + ".invalid", base + "@other.example.com", base + "/a#b", "/relative"} {
		if _, _, err := c.request(t.Context(), "GET", u, nil); err == nil {
			t.Fatal(u)
		}
	}
	if retryAfter(http.Header{"Retry-After": {"7200"}}) != 2*time.Hour {
		t.Fatal("retry interval")
	}
	if _, err := challengeCert(host, "short", nil); err == nil {
		t.Fatal("short token")
	}
	for _, name := range []string{"localhost", "*.example.com", "127.0.0.1", "a..b", "a." + strings.Repeat("b", 64)} {
		if (Config{Host: name, Directory: base, AcceptTerms: true, StateDir: t.TempDir()}).Validate() == nil {
			t.Fatal(name)
		}
	}
}
