package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/pki"
)

// The commands in the order a cluster runs them: a CA once, a key and a
// request on each node, the CA's signature, and a check before a deploy.
func TestCert(t *testing.T) {
	dir := t.TempDir()
	ca, key, crt := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "tls", "key.pem"), filepath.Join(dir, "cert.pem")
	var caKey, req, signed bytes.Buffer
	if err := cert(nil, &caKey, []string{"ca", "-cert", ca}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(caKey.String(), "PRIVATE KEY") {
		t.Fatalf("ca printed %q, want its key", caKey.String())
	}
	if b, _ := os.ReadFile(ca); bytes.Contains(b, []byte("PRIVATE")) || !bytes.Contains(b, []byte("CERTIFICATE")) {
		t.Fatalf("the CA's file: %q", b)
	}
	// Never a second CA over the first.
	if err := cert(nil, &caKey, []string{"ca", "-cert", ca}); err == nil {
		t.Fatal("ca wrote over the CA that was there")
	}

	names := []string{"node1", "10.0.0.11", "127.0.0.1"}
	if err := cert(nil, &req, append([]string{"request", "-key", key}, names...)); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(key)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("the node's key: %v, %v", st, err)
	}
	if strings.Contains(req.String(), "PRIVATE") {
		t.Fatal("the request has the key in it")
	}
	was, _ := os.ReadFile(key)

	if err := cert(&req, &signed, []string{"sign", "-ca", ca}); err == nil {
		t.Fatal("sign without NOTHING_CA_KEY")
	}
	t.Setenv("NOTHING_CA_KEY", caKey.String())
	// Don't sign a worker's claim to another node, even alongside its own name.
	for _, expected := range [][]string{
		{"node1", "10.0.0.11"},
		{"node1", "10.0.0.12", "127.0.0.1"},
		{"10.0.0.11", "node1", "127.0.0.1"},
		{"node1", "10.0.0.11", "127.0.0.1", "node2"},
	} {
		args := append([]string{"sign", "-ca", ca}, expected...)
		if err := cert(bytes.NewReader(req.Bytes()), &signed, args); err == nil || signed.Len() != 0 {
			t.Fatalf("sign with mismatched names %v: %v, wrote %d bytes", expected, err, signed.Len())
		}
	}
	if err := cert(bytes.NewReader(req.Bytes()), &bytes.Buffer{}, append([]string{"sign", "-ca", ca}, names...)); err != nil {
		t.Fatal(err)
	}
	if err := cert(bytes.NewReader(req.Bytes()), &signed, []string{"sign", "-ca", ca, "-days", "90"}); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(crt, signed.Bytes(), 0o644)
	check := func(args ...string) error {
		return cert(nil, &bytes.Buffer{}, append([]string{"check", "-ca", ca, "-cert", crt, "-key", key}, args...))
	}
	if err := check(names...); err != nil {
		t.Fatal(err)
	}
	if err := check("-days", "91", "node1"); err == nil || !strings.Contains(err.Error(), "within 91 days") {
		t.Fatalf("90 days checked for 91: %v", err)
	}
	if err := check("node2"); err == nil {
		t.Fatal("the check passes for a name it hasn't")
	}

	// A renewal keeps the node's key.
	req.Reset()
	if err := cert(nil, &req, append([]string{"request", "-key", key}, names...)); err != nil {
		t.Fatal(err)
	}
	if now, _ := os.ReadFile(key); !bytes.Equal(was, now) {
		t.Fatal("a second request made another key")
	}
}

// A CA file that can't be used is said, not passed over.
func TestCAPool(t *testing.T) {
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.pem")
	if err := cert(nil, &bytes.Buffer{}, []string{"ca", "-cert", ca}); err != nil {
		t.Fatal(err)
	}
	if _, err := caPool(ca); err != nil {
		t.Fatal(err)
	}
	if _, err := caPool(filepath.Join(dir, "none.pem")); err == nil {
		t.Fatal("a CA file that isn't there")
	}
	empty := filepath.Join(dir, "empty.pem")
	os.WriteFile(empty, []byte("not one\n"), 0o644)
	if _, err := caPool(empty); err == nil || !strings.Contains(err.Error(), "no certificates") {
		t.Fatalf("a CA file with no certificate: %v", err)
	}
}

// A node asks the cluster for its certificate: the key is made there and
// stays, the certificate is the CA's and for the names asked, and an
// answer that isn't for this key is left out of the file.
func TestCertIssue(t *testing.T) {
	dir := t.TempDir()
	caCert, caKey, err := pki.NewCA("test", 30)
	if err != nil {
		t.Fatal(err)
	}
	var other bool
	var asked struct {
		Request string `json:"request"`
		Days    int    `json:"days"`
	}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/certificates" {
			t.Errorf("unexpected %s %s", r.Method, r.URL)
		}
		json.NewDecoder(r.Body).Decode(&asked)
		req := []byte(asked.Request)
		if strings.Contains(asked.Request, "PRIVATE") {
			t.Error("the request has the key in it")
		}
		if other {
			k, _ := pki.NewKey()
			req, _ = pki.NewRequest(k, []string{"node1"})
		}
		c, err := pki.Sign(caCert, caKey, req, 20)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		json.NewEncoder(w).Encode(map[string]string{"certificate": string(c)})
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	key, crt := filepath.Join(dir, "tls", "key.pem"), filepath.Join(dir, "tls", "cert.pem")
	names := []string{"node1", "10.0.0.11"}
	args := append([]string{"-key", key, "-cert", crt, "-days", "20"}, names...)
	if err := certIssue(context.Background(), c, args); err != nil {
		t.Fatal(err)
	}
	if asked.Days != 20 {
		t.Errorf("asked for %d days, want 20", asked.Days)
	}
	if st, err := os.Stat(key); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("the node's key: %v, %v", st, err)
	}
	k, _ := os.ReadFile(key)
	got, _ := os.ReadFile(crt)
	if err := pki.Check(caCert, got, k, names, 10); err != nil {
		t.Fatal(err)
	}
	// Again: the same key, a new certificate. An agent may be reading the
	// one that's there, so it's replaced whole, never written into: a
	// second name for the first still has the first.
	held := filepath.Join(dir, "held.pem")
	if err := os.Link(crt, held); err != nil {
		t.Fatal(err)
	}
	if err := certIssue(context.Background(), c, args); err != nil {
		t.Fatal(err)
	}
	if was, _ := os.ReadFile(held); !bytes.Equal(was, got) {
		t.Fatal("the certificate was written into in place: a reader could get half of it")
	}
	if _, err := os.Stat(crt + ".new"); err == nil {
		t.Fatal("the new certificate's file is left beside it")
	}
	if again, _ := os.ReadFile(key); !bytes.Equal(again, k) {
		t.Fatal("a second key over the first")
	}
	second, _ := os.ReadFile(crt)
	if bytes.Equal(second, got) || pki.Check(caCert, second, k, names, 10) != nil {
		t.Fatal("no new certificate the second time")
	}
	// A certificate for another key never replaces the one in use.
	other = true
	if err := certIssue(context.Background(), c, args); err == nil {
		t.Fatal("took a certificate that isn't this key's")
	}
	if now, _ := os.ReadFile(crt); !bytes.Equal(now, second) {
		t.Fatal("the certificate in use was written over")
	}
	if _, err := os.Stat(crt + ".new"); err == nil {
		t.Fatal("a half-written certificate is left")
	}
}
