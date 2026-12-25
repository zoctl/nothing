package agent

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
)

func TestScopedWorker(t *testing.T) {
	token := "worker-v1." + strings.Repeat("b", 64)
	base := "name: worker1\nadvertise: 10.0.0.21:4650\nservers: [10.0.0.11:4650]\ntokenFile: " + write(t, "token", token) + "\n"
	secure := "tls: {ca: ca, cert: cert, key: key}\n"
	for _, bad := range []string{base, base + secure + "server: true", base + secure + "workersFile: missing"} {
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
