package acme

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zoctl/nothing/internal/privatefs"
)

type Config struct {
	Host        string `json:"host"`
	Directory   string `json:"directory"`
	StateDir    string `json:"stateDir"`
	AcceptTerms bool   `json:"acceptTerms"`
	Roots       string `json:"roots,omitempty"`
}

var dnsLabel = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func (c Config) Validate() error {
	if !c.AcceptTerms || origin(c.Directory) == "" {
		return errors.New("acme needs an HTTPS directory and acceptTerms: true")
	}
	if !filepath.IsAbs(c.StateDir) || filepath.Clean(c.StateDir) != c.StateDir || c.Roots != "" && !filepath.IsAbs(c.Roots) {
		return errors.New("acme needs an absolute stateDir and absolute roots path if set")
	}
	if len(c.Host) > 253 || !strings.Contains(c.Host, ".") || net.ParseIP(c.Host) != nil {
		return errors.New("acme needs a DNS host")
	}
	for label := range strings.SplitSeq(c.Host, ".") {
		if !dnsLabel.MatchString(label) {
			return errors.New("invalid acme DNS label")
		}
	}
	return nil
}

// Keep the account and the last complete pair in one atomic update. Neither
// the key material nor challenge responses belong in replicated state.
type state struct {
	Host, Directory     string
	Account, Key, Chain []byte
}

type Manager struct {
	cfg                Config
	dir                *os.File
	state              state
	roots              *x509.CertPool
	transport          http.RoundTripper
	current, challenge atomic.Pointer[tls.Certificate]
}

const stateFile = "acme.json"

func Open(cfg Config) (*Manager, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	d, err := privatefs.LockDir(cfg.StateDir, "acme")
	if err != nil {
		return nil, err
	}
	m := &Manager{cfg: cfg, dir: d}
	if err = m.load(); err != nil {
		m.Close()
		return nil, err
	}
	return m, nil
}

func (m *Manager) Close() { m.dir.Close() }

func (m *Manager) load() error {
	if m.cfg.Roots != "" {
		b, err := os.ReadFile(m.cfg.Roots)
		m.roots = x509.NewCertPool()
		if err != nil || !m.roots.AppendCertsFromPEM(b) {
			return errors.New("cannot load ACME certificate roots")
		}
	}
	path := filepath.Join(m.dir.Name(), stateFile)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return err
		}
		key, err := k.Bytes()
		if err != nil {
			return err
		}
		return m.save(state{Host: m.cfg.Host, Directory: m.cfg.Directory, Account: key})
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 512<<10 {
		return errors.New("unsafe ACME state file")
	}
	b, err := os.ReadFile(path)
	s := &m.state
	if err != nil || json.Unmarshal(b, s) != nil || s.Host != m.cfg.Host || s.Directory != m.cfg.Directory {
		return errors.New("invalid ACME state or host/directory changed")
	}
	if _, err = ecdsa.ParseRawPrivateKey(elliptic.P256(), s.Account); err != nil {
		return errors.New("invalid ACME account key")
	}
	if len(s.Chain) == 0 && len(s.Key) == 0 {
		return nil
	}
	pair, err := m.verify(*s)
	var expired x509.CertificateInvalidError
	if errors.As(err, &expired) && expired.Reason == x509.Expired && time.Now().After(expired.Cert.NotAfter) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("cached ACME certificate: %w", err)
	}
	m.current.Store(pair)
	return nil
}

func (m *Manager) save(s state) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(m.dir.Name(), ".acme-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(m.dir.Name(), stateFile)); err != nil {
		return err
	}
	m.state = s
	return m.dir.Sync()
}

func (m *Manager) verify(s state) (*tls.Certificate, error) {
	key, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), s.Key)
	if err != nil || bytes.Equal(s.Key, s.Account) {
		return nil, errors.New("invalid ACME leaf key")
	}
	pair := &tls.Certificate{PrivateKey: key}
	pool := x509.NewCertPool()
	for data := bytes.TrimSpace(s.Chain); len(data) > 0; {
		block, rest := pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" || !bytes.HasPrefix(data, []byte("-----BEGIN CERTIFICATE-----")) {
			return nil, errors.New("invalid ACME certificate chain")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, errors.New("invalid ACME certificate")
		}
		if pair.Leaf == nil {
			pair.Leaf = cert
		} else {
			pool.AddCert(cert)
		}
		pair.Certificate = append(pair.Certificate, block.Bytes)
		data = bytes.TrimSpace(rest)
	}
	leaf := pair.Leaf
	if leaf == nil || leaf.IsCA || !key.PublicKey.Equal(leaf.PublicKey) ||
		len(leaf.DNSNames) != 1 || leaf.DNSNames[0] != m.cfg.Host ||
		len(leaf.IPAddresses)+len(leaf.EmailAddresses)+len(leaf.URIs) != 0 {
		return nil, errors.New("unexpected ACME certificate identity")
	}
	if _, err = leaf.Verify(x509.VerifyOptions{DNSName: m.cfg.Host, Roots: m.roots, Intermediates: pool}); err != nil {
		return nil, err
	}
	return pair, nil
}

// Never issue on demand. Only a CA offering exactly acme-tls/1 gets the
// temporary proof, and only for the duration of the authorization.
const protocol = "acme-tls/1"

func (m *Manager) TLSConfig() *tls.Config {
	cfg := &tls.Config{SessionTicketsDisabled: true}
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		if !strings.EqualFold(hello.ServerName, m.cfg.Host) {
			return nil, errors.New("unexpected ingress server name")
		}
		if len(hello.SupportedProtos) == 1 && hello.SupportedProtos[0] == protocol {
			cert := m.challenge.Load()
			if cert == nil {
				return nil, errors.New("no ACME challenge")
			}
			return &tls.Config{Certificates: []tls.Certificate{*cert}, NextProtos: []string{protocol}, SessionTicketsDisabled: true}, nil
		}
		return nil, nil
	}
	cfg.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		pair := m.current.Load()
		if pair == nil || !time.Now().Before(pair.Leaf.NotAfter) {
			return nil, errors.New("no current ACME certificate")
		}
		return pair, nil
	}
	return cfg
}

// RFC 8737: the critical acmeIdentifier is a DER OCTET STRING containing
// the SHA-256 digest of the key authorization.
func challengeCert(host, token string, jwk []byte) (*tls.Certificate, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(raw) < 16 || encode(raw) != token {
		return nil, errors.New("invalid ACME challenge token")
	}
	value, err := asn1.Marshal(digest([]byte(token + "." + encode(digest(jwk)))))
	if err != nil {
		return nil, err
	}
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{host},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		ExtraExtensions: []pkix.Extension{{
			Id: asn1.ObjectIdentifier{1, 3, 6, 1, 5, 5, 7, 1, 31}, Critical: true, Value: value,
		}},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &k.PublicKey, k)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: k}, nil
}

func due(pair *tls.Certificate) bool {
	if pair == nil {
		return true
	}
	leaf := pair.Leaf
	return time.Until(leaf.NotAfter) <= leaf.NotAfter.Sub(leaf.NotBefore)/3
}

func (m *Manager) refresh(ctx context.Context) error {
	old := m.current.Load()
	if !due(old) {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	account, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), m.state.Account)
	if err != nil {
		return err
	}
	jwk, err := publicKey(account)
	if err != nil {
		return err
	}
	hc := &http.Client{
		Transport: m.transport, Timeout: 30 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	c := &client{http: hc, origin: origin(m.cfg.Directory), key: account, jwk: jwk}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{DNSNames: []string{m.cfg.Host}}, key)
	if err != nil {
		return err
	}
	next := m.state
	next.Key, err = key.Bytes()
	if err != nil {
		return err
	}
	next.Chain, err = c.issue(ctx, m, csr)
	if err != nil {
		return err
	}
	pair, err := m.verify(next)
	if err != nil || due(pair) || old != nil && !pair.Leaf.NotAfter.After(old.Leaf.NotAfter) {
		return errors.New("ACME replacement failed certificate or lifetime checks")
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = m.save(next); err != nil {
		return err
	}
	m.current.Store(pair)
	return nil
}

func (m *Manager) Run(ctx context.Context, logf func(string, ...any)) {
	for ctx.Err() == nil {
		delay := time.Hour
		if err := m.refresh(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			var failure *httpError
			if errors.As(err, &failure) {
				delay = max(delay, failure.retry)
			}
			logf("ingress ACME: %v; retry in %s", err, delay)
		} else {
			end := m.current.Load().Leaf.NotAfter
			logf("ingress ACME: certificate expires %s", end.UTC().Format(time.RFC3339))
			delay = min(12*time.Hour, max(time.Minute, time.Until(end)/6))
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
