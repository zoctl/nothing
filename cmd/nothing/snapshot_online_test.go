package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestSnapshotOnline(t *testing.T) {
	key, src, archive, _ := snapshotFixture(t)
	raw := snapshotRead(t, src)
	calls := 0
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "POST" || r.URL.Scheme != "https" || r.URL.RequestURI() != "/v1/snapshot" ||
			r.Header.Get("Authorization") != "Bearer private-token" || r.Body != nil {
			t.Fatal("unexpected snapshot request")
		}
		if r.Host == "first" {
			http.Error(w, "private-error", 503)
			return
		}
		w.Write(raw)
	})
	client := func() (*api.Client, error) {
		return &api.Client{Token: "private-token", Addrs: []string{"https://first", "https://second/"}, HTTP: &http.Client{Transport: handlerTransport{h}}}, nil
	}
	args := []string{"save", "-online", "-key-file", key, "-out", archive}
	var out bytes.Buffer
	if err := snapshotWithClient(t.Context(), &out, append(args, "-in", src), client); err == nil || calls != 0 {
		t.Fatal("accepted both -in and -online")
	}
	if err := snapshotWithClient(t.Context(), &out, args, client); err != nil || calls != 2 || !strings.Contains(out.String(), "index 8") || strings.Contains(out.String(), "private-") {
		t.Fatal("online save did not report just the checkpoint result after failover")
	}
	enc := snapshotRead(t, archive)
	if !bytes.HasPrefix(enc, []byte(snapshotHeader)) || bytes.Contains(enc, raw) || bytes.Contains(enc, []byte("private-")) {
		t.Fatal("published plaintext")
	}
	runSnapshot(t, true, "verify", "-key-file", key, "-in", archive)
	if err := snapshotWithClient(t.Context(), io.Discard, args, client); err == nil || !bytes.Equal(snapshotRead(t, archive), enc) {
		t.Fatal("replaced an existing archive")
	}
}

func TestSnapshotOnlineRefusals(t *testing.T) {
	key, _, archive, _ := snapshotFixture(t)
	args := []string{"save", "-online", "-key-file", key, "-out", archive}
	for _, tc := range []struct {
		name, token, addr, redirect string
		status, calls               int
	}{
		{"missing token", "", "https://second", "", 0, 0},
		{"worker", "worker-v1." + strings.Repeat("a", 64), "https://second", "", 0, 0},
		{"http fallback", "t", "http://second", "", 0, 0},
		{"userinfo", "t", "https://private-user@second", "", 0, 0},
		{"path", "t", "https://second/path", "", 0, 0},
		{"downgrade", "t", "https://second", "http://first/private-path", 307, 1},
		{"other host", "t", "https://second", "https://third/private-path", 308, 1},
		{"denied", "t", "https://second", "", 403, 1},
		{"bad checkpoint", "t", "https://second", "", 200, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if calls > tc.calls {
					t.Fatal("unexpected request")
				}
				if tc.redirect != "" {
					w.Header().Set("Location", tc.redirect)
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, "private-body")
			})
			var out bytes.Buffer
			err := snapshotWithClient(t.Context(), &out, args, func() (*api.Client, error) {
				return &api.Client{Token: tc.token, Addrs: []string{"https://first", tc.addr}, HTTP: &http.Client{Transport: handlerTransport{h}}}, nil
			})
			if err == nil || strings.Contains(err.Error(), "private-") || out.Len() != 0 || calls != tc.calls {
				t.Fatal("did not fail cleanly")
			}
			if _, err := os.Lstat(archive); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("published rejected snapshot")
			}
		})
	}
	tr := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	c := &api.Client{Token: "t", HTTP: &http.Client{Transport: tr}}
	if _, err := onlineSnapshot(t.Context(), c); err == nil || !strings.Contains(err.Error(), "TLS verification") {
		t.Fatal("accepted unverified TLS")
	}
}

func TestSnapshotOnlineSize(t *testing.T) {
	for _, tc := range []struct {
		length int64
		body   string
		ok     bool
	}{
		{4, "1234", true}, {-1, "1234", true}, {-1, "12345", false}, {5, "12345", false}, {4, "123", false},
	} {
		resp := &http.Response{ContentLength: tc.length, Body: io.NopCloser(strings.NewReader(tc.body))}
		b, err := readOnlineSnapshot(resp, 4)
		if (err == nil) != tc.ok || (tc.ok && string(b) != tc.body) || (!tc.ok && b != nil) {
			t.Fatal("wrong response size handling")
		}
	}
}

func TestSnapshotOnlineCA(t *testing.T) {
	key, src, archive, _ := snapshotFixture(t)
	args := []string{"save", "-online", "-key-file", key, "-out", archive}
	bad := write(t, "private-ca.pem", "not a certificate")
	good := filepath.Join(t.TempDir(), "ca.pem")
	if err := cert(nil, io.Discard, []string{"ca", "-cert", good}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NOTHING_TOKEN", "private-token")
	// Even if the CA check regresses, the address must never be dialed.
	t.Setenv("NOTHING_ADDR", "http://first")
	for _, tc := range []struct{ name, config, env string }{
		{"missing env CA overrides valid config", good, bad + ".missing"},
		{"invalid config CA", bad, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NOTHING_CONFIG", write(t, "agent.yaml", "tls:\n  ca: "+tc.config+"\n"))
			t.Setenv("NOTHING_CACERT", tc.env)
			var out bytes.Buffer
			err := dispatch(t.Context(), &out, "snapshot", args)
			if err == nil || !strings.Contains(err.Error(), "CA") || strings.Contains(err.Error(), "private-") || out.Len() != 0 {
				t.Fatal("expected a clean CA failure before making a request")
			}
			if _, err := os.Lstat(archive); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("published with an invalid CA")
			}
			runSnapshot(t, true, "save", "-key-file", key, "-in", src, "-out", filepath.Join(t.TempDir(), "offline"))
		})
	}
	t.Setenv("NOTHING_CONFIG", write(t, "agent.yaml", "{}"))
	t.Setenv("NOTHING_CACERT", "")
	if _, err := snapshotClient(); err != nil {
		t.Fatal("system roots should be allowed when no CA is configured")
	}
	t.Setenv("NOTHING_CONFIG", write(t, "agent.yaml", "tls:\n  ca: "+bad+"\n"))
	t.Setenv("NOTHING_CACERT", good)
	c, err := snapshotClient()
	if err != nil {
		t.Fatal(err)
	}
	if cfg := c.HTTP.Transport.(*http.Transport).TLSClientConfig; cfg == nil || cfg.RootCAs == nil {
		t.Fatal("valid environment CA did not override the config")
	}
}

func TestSnapshotOnlineCancel(t *testing.T) {
	key, src, archive, _ := snapshotFixture(t)
	args := []string{"save", "-online", "-key-file", key, "-out", archive}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	t.Setenv("NOTHING_CONFIG", write(t, "agent.yaml", "{}"))
	t.Setenv("NOTHING_ADDR", "http://first")
	t.Setenv("NOTHING_TOKEN", "")
	t.Setenv("NOTHING_CACERT", "")
	if err := dispatch(ctx, io.Discard, "snapshot", args); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled dispatch: %v", err)
	}
	raw := snapshotRead(t, src)
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusOK} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				cancel()
				if !errors.Is(r.Context().Err(), context.Canceled) {
					t.Fatal("dispatch cancellation did not reach the request")
				}
				w.WriteHeader(status)
				w.Write(raw)
			})
			var out bytes.Buffer
			err := snapshotWithClient(ctx, &out, args, func() (*api.Client, error) {
				return &api.Client{Token: "t", Addrs: []string{"https://first", "https://second"}, HTTP: &http.Client{Transport: handlerTransport{h}}}, nil
			})
			if !errors.Is(err, context.Canceled) || calls != 1 || out.Len() != 0 {
				t.Fatalf("canceled save: %v, %d requests, %d output bytes", err, calls, out.Len())
			}
			if _, err := os.Lstat(archive); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("published canceled snapshot")
			}
		})
	}
}

func TestSnapshotOnlineCancelRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The pipe write blocks until the client is reading the response.
		io.WriteString(w, "partial")
		cancel()
	})
	c := &api.Client{Token: "t", Addrs: []string{"https://first"}, HTTP: &http.Client{Transport: streamTransport{h}}}
	if raw, err := onlineSnapshot(ctx, c); !errors.Is(err, context.Canceled) || raw != nil {
		t.Fatalf("canceled response: %v, %d bytes", err, len(raw))
	}
}

func TestSnapshotCanceledPublish(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := publishSnapshot(ctx, filepath.Join(dir, "archive"), []byte("data")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled publish: %v", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal("canceled publish left files behind")
	}
}
