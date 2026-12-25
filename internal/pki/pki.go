// Package pki makes what a cluster needs to speak TLS: a certificate
// authority, a key and a request on each node, and the CA's signature on
// it. Keys are ECDSA P-256.
package pki

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"slices"
	"time"
)

// now is the clock, for tests.
var now = time.Now

const day = 24 * time.Hour

func serial() (*big.Int, error) {
	return rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
}

func newKey() (*ecdsa.PrivateKey, []byte, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	return key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

func parseKey(b []byte) (*ecdsa.PrivateKey, error) {
	block := find(b, "PRIVATE KEY", "EC PRIVATE KEY")
	if block == nil {
		return nil, errors.New("no private key in it")
	}
	if block.Type == "EC PRIVATE KEY" {
		return x509.ParseECPrivateKey(block.Bytes)
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	key, ok := k.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("a %T, not an ECDSA key", k)
	}
	return key, nil
}

// find is the first PEM block in b of one of types.
func find(b []byte, types ...string) *pem.Block {
	for {
		var block *pem.Block
		if block, b = pem.Decode(b); block == nil {
			return nil
		}
		for _, t := range types {
			if block.Type == t {
				return block
			}
		}
	}
}

func parseCert(b []byte) (*x509.Certificate, error) {
	block := find(b, "CERTIFICATE")
	if block == nil {
		return nil, errors.New("no certificate in it")
	}
	return x509.ParseCertificate(block.Bytes)
}

// NewCA makes a certificate authority that signs nodes' certificates for
// days, and nothing else: no CA under it.
func NewCA(name string, days int) (cert, key []byte, err error) {
	k, key, err := newKey()
	if err != nil {
		return nil, nil, err
	}
	sn, err := serial()
	if err != nil {
		return nil, nil, err
	}
	t := &x509.Certificate{
		SerialNumber: sn, Subject: pkix.Name{CommonName: name},
		NotBefore: now().Add(-5 * time.Minute), NotAfter: now().Add(time.Duration(days) * day),
		IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, t, t, &k.PublicKey, k)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), key, nil
}

// NewKey makes a node's key.
func NewKey() ([]byte, error) {
	_, key, err := newKey()
	return key, err
}

// NewRequest asks for a certificate for key under names, each a DNS name
// or an IP address; the first is its common name.
func NewRequest(key []byte, names []string) ([]byte, error) {
	k, err := parseKey(key)
	if err != nil {
		return nil, fmt.Errorf("key: %w", err)
	}
	t, err := requestTemplate(names)
	if err != nil {
		return nil, err
	}
	der, err := x509.CreateCertificateRequest(rand.Reader, t, k)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}), nil
}

func requestTemplate(names []string) (*x509.CertificateRequest, error) {
	if len(names) == 0 {
		return nil, errors.New("no names")
	}
	t := &x509.CertificateRequest{Subject: pkix.Name{CommonName: names[0]}}
	for _, n := range names {
		if ip := net.ParseIP(n); ip != nil {
			t.IPAddresses = append(t.IPAddresses, ip)
		} else if n == "" || len(n) > 253 || bytes.ContainsAny([]byte(n), " \t\r\n/:") {
			return nil, fmt.Errorf("%q isn't a name or an address", n)
		} else {
			t.DNSNames = append(t.DNSNames, n)
		}
	}
	return t, nil
}

// Sign answers a request with a server certificate for its names, good
// for days and never past the CA's own end. When the signer supplies names,
// require the same common name and DNS and IP lists as NewRequest.
func Sign(caCert, caKey, request []byte, days int, names ...string) ([]byte, error) {
	ca, err := parseCert(caCert)
	if err != nil {
		return nil, fmt.Errorf("ca: %w", err)
	}
	k, err := parseKey(caKey)
	if err != nil {
		return nil, fmt.Errorf("ca key: %w", err)
	}
	if pub, ok := ca.PublicKey.(*ecdsa.PublicKey); !ok || !pub.Equal(&k.PublicKey) {
		return nil, errors.New("ca key: not this CA's key")
	}
	block := find(request, "CERTIFICATE REQUEST")
	if block == nil {
		return nil, errors.New("request: no certificate request in it")
	}
	req, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	if err := req.CheckSignature(); err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}
	if len(req.DNSNames)+len(req.IPAddresses) == 0 {
		return nil, errors.New("request: no names")
	}
	if len(names) > 0 {
		want, err := requestTemplate(names)
		if err != nil {
			return nil, err
		}
		if req.Subject.CommonName != want.Subject.CommonName || !slices.Equal(req.DNSNames, want.DNSNames) || !slices.EqualFunc(req.IPAddresses, want.IPAddresses, net.IP.Equal) {
			return nil, errors.New("request: names do not match the signer's list")
		}
	}
	sn, err := serial()
	if err != nil {
		return nil, err
	}
	end := now().Add(time.Duration(days) * day)
	if end.After(ca.NotAfter) {
		end = ca.NotAfter
	}
	t := &x509.Certificate{
		SerialNumber: sn, Subject: pkix.Name{CommonName: req.Subject.CommonName},
		NotBefore: now().Add(-5 * time.Minute), NotAfter: end,
		DNSNames: req.DNSNames, IPAddresses: req.IPAddresses,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, t, ca, req.PublicKey, k)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil
}

// Check says what keeps cert from serving names for another days: it
// isn't the CA's, isn't key's, lacks a name, or ends before then. key may
// be nil.
func Check(caCert, cert, key []byte, names []string, days int) error {
	ca, err := parseCert(caCert)
	if err != nil {
		return fmt.Errorf("ca: %w", err)
	}
	c, err := parseCert(cert)
	if err != nil {
		return err
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	at := now().Add(time.Duration(days) * day)
	for _, n := range names {
		if _, err := c.Verify(x509.VerifyOptions{Roots: pool, DNSName: n, CurrentTime: at}); err != nil {
			// As it stands today, to tell an end that's near from the rest.
			if _, today := c.Verify(x509.VerifyOptions{Roots: pool, DNSName: n, CurrentTime: now()}); today == nil {
				return fmt.Errorf("it ends %s, within %d days", c.NotAfter.Format("2 Jan 2006"), days)
			}
			return err
		}
	}
	if key != nil {
		k, err := parseKey(key)
		if err != nil {
			return fmt.Errorf("key: %w", err)
		}
		if pub, ok := c.PublicKey.(*ecdsa.PublicKey); !ok || !pub.Equal(&k.PublicKey) {
			return errors.New("it isn't this key's")
		}
	}
	return nil
}

// Names is the names and addresses in a certificate and when it ends.
func Names(cert []byte) ([]string, time.Time, error) {
	c, err := parseCert(cert)
	if err != nil {
		return nil, time.Time{}, err
	}
	names := append([]string{}, c.DNSNames...)
	for _, ip := range c.IPAddresses {
		names = append(names, ip.String())
	}
	return names, c.NotAfter, nil
}
