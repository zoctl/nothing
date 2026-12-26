package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/pki"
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
	d, err := lockPrivateDir(*dir, "cert renew")
	if err != nil {
		return err
	}
	defer d.Close()
	files, err := readRenewalFiles(*dir)
	if err != nil {
		return err
	}
	renewal, err := pki.NewRenewal(files["ca.pem"], files["key.pem"], fs.Args())
	if err != nil {
		return err
	}
	end, err := renewal.Check(files["cert.pem"])
	if err != nil {
		return fmt.Errorf("cert renew: current certificate: %w", err)
	}
	window := time.Duration(*before) * 24 * time.Hour
	if time.Until(end) > window {
		_, err = fmt.Fprintln(out, "not due; certificate expires", end.UTC().Format(time.RFC3339))
		return err
	}
	c, err := client(renewal.Roots)
	if err != nil {
		return err
	}
	if tok, set := os.LookupEnv("NOTHING_TOKEN"); set && tok == "" || c.Token == "" || strings.TrimSpace(c.Token) != c.Token {
		return errors.New("cert renew needs a cluster token")
	}
	data, err := signRenewal(ctx, c, renewal.Request, *days)
	if err != nil {
		return err
	}
	next, err := renewal.Check(data)
	if err != nil || !next.After(end) || time.Until(next) <= window || time.Until(next) > time.Duration(*days)*24*time.Hour+5*time.Minute {
		return errors.New("cert renew: invalid replacement certificate or lifetime; check the signer and CA expiry")
	}
	if err := replaceCertificate(ctx, d, files, data); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, "renewed; certificate expires", next.UTC().Format(time.RFC3339))
	return err
}

func signRenewal(ctx context.Context, c *api.Client, csr []byte, days int) ([]byte, error) {
	requests, err := httpsRequests(ctx, c, http.MethodPost, "/v1/certificates")
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(map[string]any{"request": string(csr), "days": days})
	if err != nil {
		return nil, err
	}
	hc := http.Client{Transport: c.HTTP.Transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, req := range requests {
		req.Header.Set("Authorization", "Bearer "+c.Token)
		req.Header.Set("Content-Type", "application/json")
		req.Body, req.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
		resp, err := hc.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			if resp.StatusCode >= 502 && resp.StatusCode <= 504 {
				continue
			}
			return nil, fmt.Errorf("cert renew: signer returned HTTP %d; check cluster token and cluster-ca", resp.StatusCode)
		}
		const limit = 64 << 10
		data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		resp.Body.Close()
		var reply struct {
			Certificate string `json:"certificate"`
		}
		if err != nil || len(data) > limit || json.Unmarshal(data, &reply) != nil {
			return nil, errors.New("cert renew: invalid signing response")
		}
		return []byte(reply.Certificate), nil
	}
	return nil, errors.New("cert renew: no HTTPS signer available")
}

func readRenewalFiles(dir string) (map[string][]byte, error) {
	files := make(map[string][]byte)
	for _, name := range []string{"ca.pem", "key.pem", "cert.pem"} {
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 || info.Mode().Perm()&0022 != 0 || name == "key.pem" && info.Mode().Perm()&0077 != 0 {
			return nil, fmt.Errorf("cert renew: missing or unsafe %s", name)
		}
		files[name], err = os.ReadFile(path)
		if err != nil {
			return nil, err
		}
	}
	return files, nil
}

func replaceCertificate(ctx context.Context, d *os.File, old map[string][]byte, data []byte) error {
	f, err := os.CreateTemp(d.Name(), ".renew-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	// Manual rotation may not take the timer's lock.
	st, err := d.Stat()
	if err != nil {
		return err
	}
	here, err := privateDirInfo(d.Name(), "cert renew")
	if err != nil || !os.SameFile(st, here) {
		return errors.New("cert renew: TLS directory changed while signing")
	}
	current, err := readRenewalFiles(d.Name())
	if err != nil {
		return err
	}
	for name, b := range old {
		if !bytes.Equal(b, current[name]) {
			return errors.New("cert renew: TLS files changed while signing")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(d.Name(), "cert.pem")); err != nil {
		return err
	}
	return d.Sync()
}
