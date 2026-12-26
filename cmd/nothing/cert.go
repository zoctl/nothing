package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/pki"
)

const certUsage = `usage:
  nothing cert ca -cert FILE [-name NAME] [-days 3650]
        a new CA: its certificate in FILE, its key on stdout, for wherever
        secrets are kept
  nothing cert request -key FILE NAME|ADDRESS...
        on a node: its key in FILE (made when it isn't there) and, on
        stdout, a request for a certificate with those names
  nothing cert sign -ca FILE [-days 825] [NAME|ADDRESS...] < REQUEST
        sign with NOTHING_CA_KEY, writing the certificate to stdout; pass
        the expected names in request order to reject a different identity
  nothing cert issue -key FILE -cert FILE [-days 825] NAME|ADDRESS...
        on a node nobody signs for (a pool's machine): its key in FILE
        (made when it isn't there) and in -cert the certificate the
        cluster signs for those names, with the CA in its Secret cluster-ca
  nothing cert renew -dir DIR [-before 30] [-days 90] NAME|ADDRESS...
        renew a valid node certificate within -before days of expiry,
        using ca.pem, cert.pem and key.pem in a private directory
  nothing cert check -ca FILE -cert FILE [-key FILE] [-days 30] NAME|ADDRESS...
        fails when the certificate isn't the CA's or the key's, lacks a
        name, or ends within the days`

// cert makes a cluster's certificates. The CA's key is never in a file
// of its making: ca prints it, sign takes it from the environment.
func cert(in io.Reader, out io.Writer, args []string) error {
	if len(args) == 0 {
		return errors.New(certUsage)
	}
	fs := flag.NewFlagSet("cert "+args[0], flag.ExitOnError)
	switch args[0] {
	case "ca":
		path := fs.String("cert", "", "where its certificate goes")
		name := fs.String("name", "nothing", "its name")
		days := fs.Int("days", 3650, "how long it signs for")
		if rest := parse(fs, args[1:]); *path == "" || len(rest) > 0 || *days < 1 {
			return errors.New(certUsage)
		}
		c, key, err := pki.NewCA(*name, *days)
		if err != nil {
			return err
		}
		// Never over one that's there: every node's certificate is its.
		if err := create(*path, c, 0o644); err != nil {
			return err
		}
		_, err = out.Write(key)
		return err
	case "request":
		path := fs.String("key", "", "the node's key")
		names := parse(fs, args[1:])
		if *path == "" || len(names) == 0 {
			return errors.New(certUsage)
		}
		_, req, err := request(*path, names)
		if err != nil {
			return err
		}
		_, err = out.Write(req)
		return err
	case "sign":
		ca := fs.String("ca", "", "the CA's certificate")
		days := fs.Int("days", 825, "how long the certificate is good for")
		names := parse(fs, args[1:])
		if *ca == "" || *days < 1 {
			return errors.New(certUsage)
		}
		key := os.Getenv("NOTHING_CA_KEY")
		if key == "" {
			return errors.New("cert sign: NOTHING_CA_KEY has no CA key")
		}
		caCert, err := os.ReadFile(*ca)
		if err != nil {
			return err
		}
		req, err := io.ReadAll(io.LimitReader(in, 1<<20))
		if err != nil {
			return err
		}
		c, err := pki.Sign(caCert, []byte(key), req, *days, names...)
		if err != nil {
			return fmt.Errorf("cert sign: %w", err)
		}
		_, err = out.Write(c)
		return err
	case "check":
		ca := fs.String("ca", "", "the CA's certificate")
		path := fs.String("cert", "", "the certificate")
		keyPath := fs.String("key", "", "its key")
		days := fs.Int("days", 30, "how long it has to be good for still")
		names := parse(fs, args[1:])
		if *ca == "" || *path == "" {
			return errors.New(certUsage)
		}
		caCert, err := os.ReadFile(*ca)
		if err != nil {
			return err
		}
		c, err := os.ReadFile(*path)
		if err != nil {
			return err
		}
		var key []byte
		if *keyPath != "" {
			if key, err = os.ReadFile(*keyPath); err != nil {
				return err
			}
		}
		if err := pki.Check(caCert, c, key, names, *days); err != nil {
			return fmt.Errorf("%s: %w", *path, err)
		}
		return nil
	}
	return errors.New(certUsage)
}

// request is the node's key at path, made when it isn't there, and a
// request for a certificate with the names.
func request(path string, names []string) (key, req []byte, err error) {
	key, err = os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if key, err = pki.NewKey(); err != nil {
			return nil, nil, err
		}
		if err = os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, nil, err
		}
		err = create(path, key, 0o600)
	}
	if err != nil {
		return nil, nil, err
	}
	req, err = pki.NewRequest(key, names)
	return key, req, err
}

// certIssue asks the cluster to sign this node's request and writes the
// certificate, whole or not at all: an agent may be serving the one
// that's there.
func certIssue(ctx context.Context, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("cert issue", flag.ExitOnError)
	keyPath := fs.String("key", "", "the node's key")
	path := fs.String("cert", "", "where its certificate goes")
	days := fs.Int("days", 0, "how long the certificate is good for")
	names := parse(fs, args)
	if *keyPath == "" || *path == "" || len(names) == 0 || *days < 0 {
		return errors.New(certUsage)
	}
	key, req, err := request(*keyPath, names)
	if err != nil {
		return err
	}
	var resp struct {
		Certificate string `json:"certificate"`
	}
	in := map[string]any{"request": string(req), "days": *days}
	if err := c.Do(ctx, http.MethodPost, "/v1/certificates", in, &resp); err != nil {
		return fmt.Errorf("cert issue: %w", err)
	}
	// What came back is this key's, or it's of no use here.
	if _, err := tls.X509KeyPair([]byte(resp.Certificate), key); err != nil {
		return fmt.Errorf("cert issue: the cluster's answer: %w", err)
	}
	tmp := *path + ".new"
	if err := os.WriteFile(tmp, []byte(resp.Certificate), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, *path)
}

// create writes a file that isn't there yet.
func create(path string, data []byte, mode os.FileMode) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}
