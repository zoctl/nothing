package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func write(t *testing.T, name, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDiscoverServersAndTokenFile(t *testing.T) {
	tok := write(t, "token", "s3cret\n")
	cfg := write(t, "agent.yaml", `name: n1
advertise: 10.0.0.2:4650
servers: ["10.0.0.1:4650", "10.0.0.2:4650", "10.0.0.3:4650"]
server: true
tokenFile: `+tok+`
tls: {ca: /etc/nothing/ca.pem, cert: c.pem, key: k.pem}
labels: {zone: a}
`)
	f := discover(cfg)
	want := []string{"https://10.0.0.2:4650", "https://10.0.0.1:4650", "https://10.0.0.3:4650"}
	if !slices.Equal(f.addrs, want) {
		t.Errorf("addrs %v, want %v", f.addrs, want)
	}
	if f.token != "s3cret" || f.ca != "/etc/nothing/ca.pem" {
		t.Errorf("token %q ca %q", f.token, f.ca)
	}
}

func TestDiscoverSkipsUnreadableToken(t *testing.T) {
	// A directory stands in for /dev/stdin: not a plain file, never read.
	cfg := write(t, "agent.yaml", `{"advertise": "10.0.0.9:4650", "servers": ["10.0.0.1:4650"], "tokenFile": "`+t.TempDir()+`"}`)
	f := discover(cfg)
	if !slices.Equal(f.addrs, []string{"http://10.0.0.1:4650"}) || f.token != "" || f.ca != "" {
		t.Errorf("got %+v", f)
	}
	if f := discover(filepath.Join(t.TempDir(), "none.yaml")); f.addrs != nil || f.token != "" {
		t.Errorf("missing config found %+v", f)
	}
}

func TestCLIEnvOverridesConfig(t *testing.T) {
	cfg := write(t, "agent.yaml", "advertise: 10.0.0.9:4650\nservers: [10.0.0.1:4650]\ntoken: fromconfig\n")
	t.Setenv("NOTHING_CONFIG", cfg)
	t.Setenv("NOTHING_ADDR", "")
	t.Setenv("NOTHING_TOKEN", "")
	t.Setenv("NOTHING_CACERT", "")
	if c := cli(); !slices.Equal(c.Addrs, []string{"http://10.0.0.1:4650"}) || c.Token != "fromconfig" {
		t.Errorf("from config: %v %q", c.Addrs, c.Token)
	}
	t.Setenv("NOTHING_ADDR", "http://a:4650,http://b:4650")
	t.Setenv("NOTHING_TOKEN", "fromenv")
	if c := cli(); !slices.Equal(c.Addrs, []string{"http://a:4650", "http://b:4650"}) || c.Token != "fromenv" {
		t.Errorf("from env: %v %q", c.Addrs, c.Token)
	}
	t.Setenv("NOTHING_CONFIG", filepath.Join(t.TempDir(), "none.yaml"))
	t.Setenv("NOTHING_ADDR", "")
	if c := cli(); !slices.Equal(c.Addrs, []string{"http://127.0.0.1:4650"}) {
		t.Errorf("default: %v", c.Addrs)
	}
}
