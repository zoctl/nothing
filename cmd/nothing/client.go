package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/zoctl/nothing/internal/api"
)

// defaultConfig is where nothing agent reads its config.
const defaultConfig = "/etc/nothing/agent.yaml"

// cli finds the cluster: NOTHING_ADDR, NOTHING_TOKEN and NOTHING_CACERT
// when they're set, and whatever they leave out from this machine's
// agent config, so a node needs no setup to run the commands.
func cli() *api.Client {
	f := cliSettings()
	pool, err := f.roots()
	if err != nil {
		fmt.Fprintln(os.Stderr, "nothing: the CA isn't used:", err)
	}
	return f.client(pool)
}

// An empty override must not silently select a local administrator instead.
func bearerClient(command string) (*api.Client, error) {
	if v, set := os.LookupEnv("NOTHING_TOKEN"); set && v == "" {
		return nil, fmt.Errorf("%s: NOTHING_TOKEN is empty", command)
	}
	f := cliSettings()
	pool, err := f.roots()
	if err != nil {
		return nil, fmt.Errorf("%s cannot load the configured CA", command)
	}
	return f.client(pool), nil
}

func cliSettings() found {
	f := discover(os.Getenv("NOTHING_CONFIG"))
	if v := os.Getenv("NOTHING_ADDR"); v != "" {
		f.addrs = strings.Split(v, ",")
	}
	if len(f.addrs) == 0 {
		f.addrs = []string{"http://127.0.0.1:4650"}
	}
	if v := os.Getenv("NOTHING_CACERT"); v != "" {
		f.ca = v
	}
	if v := os.Getenv("NOTHING_TOKEN"); v != "" {
		f.token = v
	}
	return f
}

func (f found) roots() (*x509.CertPool, error) {
	if f.ca == "" {
		return nil, nil
	}
	return caPool(f.ca)
}

func (f found) client(pool *x509.CertPool) *api.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if pool != nil {
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &api.Client{Addrs: f.addrs, HTTP: &http.Client{Transport: tr}, Token: f.token}
}

// Validate all origins before sending any credentials, even on failover.
func httpsRequests(ctx context.Context, c *api.Client, method, path string) ([]*http.Request, error) {
	if tr, ok := c.HTTP.Transport.(*http.Transport); ok && tr.TLSClientConfig != nil && tr.TLSClientConfig.InsecureSkipVerify {
		return nil, errors.New("requires TLS verification")
	}
	var requests []*http.Request
	for _, base := range c.Addrs {
		req, err := http.NewRequestWithContext(ctx, method, base, nil)
		if err != nil {
			return nil, errors.New("invalid server address")
		}
		u := req.URL
		if u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
			(u.Path != "" && u.Path != "/") || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return nil, errors.New("requires HTTPS server addresses")
		}
		u.Path, u.RawQuery, _ = strings.Cut(path, "?")
		requests = append(requests, req)
	}
	return requests, nil
}

// caPool is the CA certificates in the file at path.
func caPool(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s: no certificates in it", path)
	}
	return pool, nil
}

// found is what an agent config says about reaching the cluster.
type found struct {
	addrs     []string
	ca, token string
}

// discover reads the agent config at path (defaultConfig when empty):
// its servers as URLs, this agent first when it's one of them, its CA,
// and its token when this user may read it. A missing or unreadable
// config finds nothing.
func discover(path string) (f found) {
	if path == "" {
		path = defaultConfig
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return f
	}
	// Only the fields needed here, so a newer agent's config still reads.
	var c struct {
		Advertise string   `yaml:"advertise"`
		Servers   []string `yaml:"servers"`
		Server    bool     `yaml:"server"`
		Token     string   `yaml:"token"`
		TokenFile string   `yaml:"tokenFile"`
		TLS       *struct {
			CA string `yaml:"ca"`
		} `yaml:"tls"`
	}
	if yaml.Unmarshal(b, &c) != nil {
		return f
	}
	scheme := "http://"
	if c.TLS != nil {
		scheme = "https://"
		f.ca = c.TLS.CA
	}
	var hosts []string
	if c.Server && c.Advertise != "" {
		hosts = append(hosts, c.Advertise)
	}
	for _, s := range c.Servers {
		if s != "" && !slices.Contains(hosts, s) {
			hosts = append(hosts, s)
		}
	}
	for _, h := range hosts {
		f.addrs = append(f.addrs, scheme+h)
	}
	f.token = c.Token
	// Only a plain file: an agent started with tokenFile /dev/stdin gets
	// its token from its service manager, and reading it here would hang.
	if c.TokenFile != "" {
		if st, err := os.Stat(c.TokenFile); err == nil && st.Mode().IsRegular() {
			if b, err := os.ReadFile(c.TokenFile); err == nil {
				f.token = strings.TrimSpace(string(b))
			}
		}
	}
	return f
}
