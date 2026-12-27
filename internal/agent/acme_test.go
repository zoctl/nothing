package agent

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestACMEIngress(t *testing.T) {
	const input = `advertise: a:1
servers: [a:1]
token: x
ingress:
  listen: ":443"
  tls:
    acme:
      host: web.example.com
      directory: https://ca.example.com/directory
      stateDir: /var/lib/nothing/edge
      acceptTerms: true
`
	for from, to := range map[string]string{
		"acceptTerms: true": "acceptTerms: false",
		"https:":            "http:",
		"tls:":              "h2c: true\n  tls:",
		"acme:":             "renew: {}\n    acme:",
		"    acme:":         "    key: /a\n    cert: /b\n    acme:",
		"stateDir:":         "unknown:",
	} {
		if _, err := Parse([]byte(strings.Replace(input, from, to, 1))); err == nil {
			t.Fatal("accepted", to)
		}
	}
	c, err := Parse([]byte(input))
	if err != nil {
		t.Fatal(err)
	}
	srv := c.Ingress.ingressServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }))
	for name, want := range map[string]int{"web.example.com": 204, "WEB.example.com:443": 204, "private.example.com": 421} {
		w := httptest.NewRecorder()
		srv.Handler.ServeHTTP(w, httptest.NewRequest("GET", "https://"+name+"/", nil))
		if w.Code != want {
			t.Fatal(name, w.Code)
		}
	}
}
