package agent

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

// RenewalPolicy names the identity from inventory, not from the current leaf.
type RenewalPolicy struct {
	Names  []string `json:"names"`
	Before int      `json:"before,omitempty"`
	Days   int      `json:"days,omitempty"`
}

func (c *Config) hasRenewals() bool {
	return c.TLS != nil && c.TLS.Renew != nil || c.Ingress != nil && c.Ingress.TLS.Renew != nil
}

func (c *Config) checkRenewals() error {
	if !c.hasRenewals() {
		return nil
	}
	t := c.TLS
	if t == nil || t.Plain || server.IsWorkerToken(c.Token) {
		return errors.New("automatic renewal needs cluster TLS without plain and a full node")
	}
	if t.Renew != nil {
		if err := t.Renew.validate(t.Cert, t.Key); err != nil {
			return err
		}
		if t.CA != filepath.Join(filepath.Dir(t.Cert), "ca.pem") {
			return errors.New("tls.renew needs ca.pem beside cert.pem")
		}
	}
	if c.Ingress != nil && c.Ingress.TLS.Renew != nil {
		f := c.Ingress.TLS
		if err := f.Renew.validate(f.Cert, f.Key); err != nil {
			return err
		}
		if filepath.Dir(f.Cert) == filepath.Dir(t.Cert) || filepath.Dir(f.Cert) == filepath.Dir(t.Key) {
			return errors.New("ingress.tls.renew needs its own private directory")
		}
	}
	return nil
}

func (p *RenewalPolicy) validate(cert, key string) error {
	dir := filepath.Dir(cert)
	if !filepath.IsAbs(dir) || cert != filepath.Join(dir, "cert.pem") || key != filepath.Join(dir, "key.pem") {
		return errors.New("automatic renewal needs absolute paths to cert.pem and key.pem in the same directory")
	}
	if p.Before == 0 {
		p.Before = 30
	}
	if p.Days == 0 {
		p.Days = 90
	}
	if p.Before < 1 || p.Days <= p.Before || p.Days > 825 || len(p.Names) == 0 {
		return errors.New("automatic renewal needs names and 1 <= before < days <= 825")
	}
	for _, name := range p.Names {
		if name == "" || strings.ContainsAny(name, " /\t\r\n") {
			return errors.New("invalid certificate renewal name")
		}
	}
	return nil
}

func (c *Config) renewCertificates(ctx context.Context, hc *http.Client, logf func(string, ...any)) {
	signer := &api.Client{HTTP: hc, Token: c.Token}
	for _, host := range c.Servers {
		signer.Addrs = append(signer.Addrs, "https://"+host)
	}
	client := func(roots *x509.CertPool) (*api.Client, error) {
		// A changed ca.pem must never change where the agent sends its token.
		tr, ok := hc.Transport.(*http.Transport)
		if !ok || tr.TLSClientConfig == nil || tr.TLSClientConfig.RootCAs == nil || !tr.TLSClientConfig.RootCAs.Equal(roots) {
			return nil, errors.New("renewal CA does not match the agent's startup CA")
		}
		return signer, nil
	}
	for ctx.Err() == nil {
		delay := 12 * time.Hour
		renew := func(which, cert string, p *RenewalPolicy) {
			if p == nil || ctx.Err() != nil {
				return
			}
			var out strings.Builder
			err := RenewCertificate(ctx, &out, filepath.Dir(cert), p.Names, p.Before, p.Days, client)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				logf("%s certificate renewal failed: %v", which, err)
				delay = time.Hour
				return
			}
			logf("%s: %s", which, strings.TrimSpace(out.String()))
		}
		renew("agent", c.TLS.Cert, c.TLS.Renew)
		if c.Ingress != nil {
			f := c.Ingress.TLS
			renew("ingress", f.Cert, f.Renew)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
