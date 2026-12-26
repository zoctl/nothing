package main

import (
	"context"
	"crypto/x509"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"

	"github.com/zoctl/nothing/internal/agent"
	"github.com/zoctl/nothing/internal/api"
)

// Don't send a configured cluster token under a different directory's CA.
func renewalClient(roots *x509.CertPool) (*api.Client, error) {
	f := cliSettings()
	configured, err := f.roots()
	if err != nil || configured == nil || !configured.Equal(roots) {
		return nil, errors.New("cert renew: configured cluster CA must match ca.pem")
	}
	return f.client(roots), nil
}

// certRenew is a one-shot timer job. Never create a key or change names
// here: initial enrollment and identity changes require an operator.
func certRenew(ctx context.Context, out io.Writer, args []string, client func(*x509.CertPool) (*api.Client, error)) error {
	fs := flag.NewFlagSet("cert renew", flag.ContinueOnError)
	dir := fs.String("dir", "", "private directory holding ca.pem, cert.pem and key.pem")
	before := fs.Int("before", 30, "renew within this many days of expiry")
	days := fs.Int("days", 90, "requested lifetime in days")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" || filepath.Clean(*dir) != *dir || *before < 1 || *days <= *before || *days > 825 || fs.NArg() == 0 {
		return errors.New(certUsage)
	}
	return agent.RenewCertificate(ctx, out, *dir, fs.Args(), *before, *days, func(roots *x509.CertPool) (*api.Client, error) {
		if tok, set := os.LookupEnv("NOTHING_TOKEN"); set && tok == "" {
			return nil, errors.New("cert renew needs a cluster token")
		}
		return client(roots)
	})
}
