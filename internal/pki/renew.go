package pki

import (
	"bytes"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"time"
)

// Renewal pins both the HTTPS trust root and the identity the operator
// expects. Neither comes from the certificate being replaced.
type Renewal struct {
	Roots   *x509.CertPool
	Request []byte
	want    *x509.CertificateRequest
	caEnd   time.Time
}

func NewRenewal(caCert, key []byte, names []string) (*Renewal, error) {
	ca, err := singleCertificate(caCert)
	if err != nil || !ca.IsCA {
		return nil, errors.New("renewal needs one CA certificate")
	}
	if !singlePEM(key, "PRIVATE KEY") {
		return nil, errors.New("renewal needs a single key from nothing cert")
	}
	req, err := NewRequest(key, names)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(req)
	want, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	return &Renewal{roots, req, want, ca.NotAfter}, nil
}

// Check requires the same public key, subject and complete SAN extension
// as the local request. Hostname verification alone accepts extra names.
func (r *Renewal) Check(data []byte) (time.Time, error) {
	c, err := singleCertificate(data)
	if err != nil {
		return time.Time{}, err
	}
	if c.IsCA || c.KeyUsage != x509.KeyUsageDigitalSignature || len(c.ExtKeyUsage) != 1 || c.ExtKeyUsage[0] != x509.ExtKeyUsageServerAuth || len(c.UnknownExtKeyUsage) > 0 ||
		c.NotAfter.After(r.caEnd) || !bytes.Equal(c.RawSubject, r.want.RawSubject) ||
		!bytes.Equal(c.RawSubjectPublicKeyInfo, r.want.RawSubjectPublicKeyInfo) ||
		!bytes.Equal(san(c.Extensions), san(r.want.Extensions)) {
		return time.Time{}, errors.New("certificate does not match the renewal request or CA lifetime")
	}
	if _, err := c.Verify(x509.VerifyOptions{Roots: r.Roots, CurrentTime: now()}); err != nil {
		return time.Time{}, err
	}
	return c.NotAfter, nil
}

func san(exts []pkix.Extension) []byte {
	for _, ext := range exts {
		if ext.Id.Equal([]int{2, 5, 29, 17}) {
			return ext.Value
		}
	}
	return nil
}

func singlePEM(data []byte, kind string) bool {
	data = bytes.TrimSpace(data)
	block, rest := pem.Decode(data)
	return block != nil && block.Type == kind && len(block.Headers) == 0 && len(rest) == 0 && bytes.Equal(bytes.TrimSpace(pem.EncodeToMemory(block)), data)
}

func singleCertificate(data []byte) (*x509.Certificate, error) {
	if !singlePEM(data, "CERTIFICATE") {
		return nil, errors.New("expected a single PEM certificate from nothing cert")
	}
	return parseCert(data)
}
