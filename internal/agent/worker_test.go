package agent

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
)

func TestWorkerKeysFile(t *testing.T) {
	base := "name: voter\nadvertise: 10.0.0.11:4650\nservers: [10.0.0.11:4650]\ntoken: test\nserver: true\ntls: {ca: ca, cert: cert, key: key}\n"
	placement := `{"worker1":{"address":"10.0.0.21:4650","ip":"10.0.0.21","os":"linux","arch":"arm64","runtimes":["exec"],"cpu":2000,"memory":4096}}`
	workers := "workersFile: " + write(t, "workers", placement) + "\n"
	keys := "workerKeysFile: " + write(t, "keys", "") + "\n"
	mixed := "workersFile: " + write(t, "workers", strings.Replace(placement, `"address"`, `"tokenSHA256":"`+strings.Repeat("a", 64)+`","address"`, 1)) + "\n"
	for _, bad := range []string{keys, workers, mixed + keys, workers + "workerKeysFile: missing", workers + "workerKeysFile: " + write(t, "bad", "bad-record")} {
		if _, err := Parse([]byte(base + bad)); err == nil || strings.Contains(err.Error(), "bad-record") {
			t.Fatal("accepted invalid key config or disclosed input")
		}
	}
	network := "workerNetwork: {cidr: 10.1.0.0/24, port: 4650, template: {os: linux, arch: arm64, cpu: 1000, memory: 2048, runtimes: [exec]}}\n"
	for _, bad := range []string{network, network + workers + keys, strings.Replace(network, "10.1.", "10.0.", 1) + keys, strings.Replace(network, "10.1.", "192.0.", 1) + keys, strings.Replace(network, "4650", "0", 1) + keys, strings.Replace(network, "cpu: 1000", "cpu: 0", 1) + keys} {
		if _, err := Parse([]byte(base + bad)); err == nil {
			t.Fatal("invalid network accepted")
		}
	}
	if cfg, err := Parse([]byte(base + network + keys)); err != nil || cfg.WorkerNetwork == nil {
		t.Fatal("network", err)
	}
	c, err := Parse([]byte(base + workers + keys))
	if err != nil || len(c.Workers) != 1 || c.WorkerKeysFile == "" {
		t.Fatalf("preapproval: %v", err)
	}
}

func TestScopedWorker(t *testing.T) {
	token := "worker-v1." + strings.Repeat("b", 64)
	base := "name: worker1\nadvertise: 10.0.0.21:4650\nservers: [10.0.0.11:4650]\ntokenFile: " + write(t, "token", token) + "\n"
	secure := "tls: {ca: ca, cert: cert, key: key}\n"
	for _, bad := range []string{base, base + secure + "server: true", base + secure + "workersFile: missing",
		base + secure + "recoveryOnly: true",
		base + secure + "tcpRoutes: [{listen: '127.0.0.1:15432', service: pg, port: sql}]"} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatal("unsafe worker config accepted")
		}
	}
	c, err := Parse([]byte(base + secure + "ingress: {listen: ':8080'}"))
	if err != nil {
		t.Fatal(err)
	}
	if c.Ingress != nil || c.DNS.Listen != "off" {
		t.Fatal("unexpected listener")
	}
	h := c.handler(nil, node.New(node.Config{Name: c.Name}).Handler(), http.NotFoundHandler())
	callback := server.CallbackToken(token, c.Name)
	for _, test := range []struct {
		url, auth string
		want      int
	}{
		{"https://example.com/v1/agent/top", callback, 200},
		{"http://example.com/v1/agent/top", callback, 401},
		{"https://example.com/v1/agent/top", token, 401},
		{"https://example.com/v1/agent/top", server.CallbackToken(token, "other"), 401},
		{"https://example.com/v1/status", callback, 401},
	} {
		r := httptest.NewRequest("GET", test.url, nil)
		r.Header.Set("Authorization", "Bearer "+test.auth)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != test.want {
			t.Errorf("%s: got %d want %d", test.url, w.Code, test.want)
		}
	}
}
