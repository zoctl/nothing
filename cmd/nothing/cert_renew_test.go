package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/pki"
)

func TestCertRenewFlags(t *testing.T) {
	for _, args := range []string{"", "-dir .", "-dir . -days 826 n1", "-dir . -before 0 n1", "-dir . -before 90 n1", "-dir . -before 30 -days 29 n1"} {
		if err := certRenew(t.Context(), io.Discard, strings.Fields(args), nil); err == nil || err.Error() != certUsage {
			t.Fatalf("%s: %v", args, err)
		}
	}
}

func TestRenewalClient(t *testing.T) {
	t.Setenv("NOTHING_CONFIG", filepath.Join(t.TempDir(), "no-config"))
	t.Setenv("NOTHING_TOKEN", "test")
	t.Setenv("NOTHING_ADDR", "https://cluster")
	ca, _, err := pki.NewCA("test", 365)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca)
	t.Setenv("NOTHING_CACERT", "")
	if _, err := renewalClient(roots); err == nil {
		t.Fatal("missing CA")
	}
	t.Setenv("NOTHING_CACERT", write(t, "ca.pem", string(ca)))
	if _, err := renewalClient(x509.NewCertPool()); err == nil {
		t.Fatal("accepted different CA")
	}
	c, err := renewalClient(roots)
	if err != nil {
		t.Fatal(err)
	}
	cfg := c.HTTP.Transport.(*http.Transport).TLSClientConfig
	if cfg == nil || cfg.InsecureSkipVerify || cfg.RootCAs != roots {
		t.Fatal("HTTPS not pinned to renewal CA")
	}
}

func TestCertRenew(t *testing.T) {
	t.Setenv("NOTHING_TOKEN", "test")
	names := []string{"n1", "10.0.0.11", "localhost", "::1"}
	ca, signer, err := pki.NewCA("test", 365)
	if err != nil {
		t.Fatal(err)
	}
	key, err := pki.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	csr, err := pki.NewRequest(key, names)
	if err != nil {
		t.Fatal(err)
	}
	initial, err := pki.Sign(ca, signer, csr, 20)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []string{
		"renew", "not due", "wrong inventory", "missing key", "public key file", "symlink", "locked", "http fallback", "empty override",
		"redirect", "denied", "oversized", "extra name", "another key", "another CA", "too short", "too long", "bundle", "rotated", "cancel",
	} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(os.Chmod(dir, 0700))
			write := func(name string, b []byte) { t.Helper(); must(os.WriteFile(filepath.Join(dir, name), b, 0600)) }
			write("ca.pem", ca)
			write("cert.pem", initial)
			if tc != "missing key" {
				write("key.pem", key)
			}
			path := filepath.Join(dir, "cert.pem")
			old, err := os.Stat(path)
			must(err)
			args := []string{"-dir", dir}
			addrs := []string{"https://cluster"}
			wantCalls := 0
			switch tc {
			case "not due":
				args = append(args, "-before", "5")
			case "wrong inventory":
				args = append(args, "other")
			case "missing key":
			case "public key file":
				must(os.Chmod(filepath.Join(dir, "key.pem"), 0644))
			case "symlink":
				must(os.Rename(path, path+".real"))
				must(os.Symlink(path+".real", path))
			case "locked":
				d, err := lockPrivateDir(dir, "test")
				must(err)
				defer d.Close()
			case "http fallback":
				addrs = append(addrs, "http://another")
			case "empty override":
				t.Setenv("NOTHING_TOKEN", "")
			default:
				wantCalls = 1
			}
			args = append(args, names...)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if calls > 1 || r.Method != "POST" || r.URL.String() != "https://cluster/v1/certificates" || r.Header.Get("Authorization") != "Bearer test" {
					t.Fatal("unexpected request")
				}
				var req struct {
					Request string
					Days    int
				}
				if json.NewDecoder(r.Body).Decode(&req) != nil || strings.Contains(req.Request, "PRIVATE") || req.Days != 90 {
					t.Fatal("unexpected signing payload")
				}
				request := []byte(req.Request)
				signed, err := pki.Sign(ca, signer, request, req.Days, names...)
				must(err)
				switch tc {
				case "redirect":
					http.Redirect(w, r, "https://cluster/other", http.StatusTemporaryRedirect)
					return
				case "denied":
					http.Error(w, "private error", http.StatusForbidden)
					return
				case "oversized":
					io.WriteString(w, strings.Repeat(" ", 64<<10))
				case "extra name":
					other, _ := pki.NewRequest(key, append(names, "extra"))
					signed, err = pki.Sign(ca, signer, other, 90)
				case "another key":
					otherKey, _ := pki.NewKey()
					other, _ := pki.NewRequest(otherKey, names)
					signed, err = pki.Sign(ca, signer, other, 90)
				case "another CA":
					root, k, _ := pki.NewCA("other", 365)
					signed, err = pki.Sign(root, k, request, 90)
				case "too short":
					signed, err = pki.Sign(ca, signer, request, 25)
				case "too long":
					signed, err = pki.Sign(ca, signer, request, 100)
				case "bundle":
					signed = append(signed, ca...)
				case "rotated":
					write("ca.pem", []byte("changed"))
				case "cancel":
					cancel()
				}
				must(err)
				json.NewEncoder(w).Encode(map[string]string{"certificate": string(signed)})
			})
			client := func(pool *x509.CertPool) (*api.Client, error) {
				want := x509.NewCertPool()
				want.AppendCertsFromPEM(ca)
				if !pool.Equal(want) {
					t.Fatal("wrong HTTPS roots")
				}
				return &api.Client{Token: "test", Addrs: addrs, HTTP: &http.Client{Transport: handlerTransport{h}}}, nil
			}
			var out strings.Builder
			err = certRenew(ctx, &out, args, client)
			if calls != wantCalls {
				t.Fatalf("%d requests, want %d; %v", calls, wantCalls, err)
			}
			cert, readErr := os.ReadFile(path)
			must(readErr)
			info, statErr := os.Stat(path)
			must(statErr)
			if tc == "renew" {
				if err != nil || !strings.HasPrefix(out.String(), "renewed;") || os.SameFile(old, info) || info.Mode().Perm() != 0600 {
					t.Fatalf("renewal: %q %v", out.String(), err)
				}
				must(pki.Check(ca, cert, key, names, 89))
				// The next run must not need the signer again.
				out.Reset()
				must(certRenew(ctx, &out, args, nil))
				if !strings.HasPrefix(out.String(), "not due;") {
					t.Fatal(out.String())
				}
			} else {
				if !bytes.Equal(cert, initial) || !os.SameFile(old, info) {
					t.Fatal("unexpected replacement")
				}
				if tc == "not due" {
					if err != nil || !strings.HasPrefix(out.String(), "not due;") {
						t.Fatal(err)
					}
				} else if err == nil || strings.Contains(err.Error(), "private error") || out.Len() != 0 {
					t.Fatalf("unexpected result: %q %v", out.String(), err)
				}
			}
			got, err := os.ReadFile(filepath.Join(dir, "key.pem"))
			if tc == "missing key" {
				if !os.IsNotExist(err) {
					t.Fatal("created key")
				}
			} else if err != nil || !bytes.Equal(key, got) {
				t.Fatal("modified key")
			}
			if tmp, _ := filepath.Glob(filepath.Join(dir, ".renew-*")); len(tmp) > 0 {
				t.Fatal("temporary file left behind")
			}
		})
	}
}
