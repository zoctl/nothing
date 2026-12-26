package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/pki"
)

func TestRenewalConfig(t *testing.T) {
	const base = "name: node1\nadvertise: 10.0.0.12:4650\nservers: [10.0.0.11:4650]\ntoken: test\n"
	const agentTLS = "tls: {ca: /tls/ca.pem, cert: /tls/cert.pem, key: /tls/key.pem, renew: {names: [node1, '::1']}}\n"
	const edge = "ingress: {listen: ':8443', tls: {cert: /edge/cert.pem, key: /edge/key.pem, renew: {names: [web.example.com], before: 8, days: 14}}}\n"
	c, err := Parse([]byte(base + agentTLS + edge))
	if err != nil {
		t.Fatal(err)
	}
	if c.TLS.Renew.Before != 30 || c.TLS.Renew.Days != 90 || c.Ingress.TLS.Renew.Before != 8 || c.Ingress.TLS.Renew.Days != 14 {
		t.Fatal("wrong renewal defaults")
	}
	worker := write(t, "token", "worker-v1."+strings.Repeat("a", 64))
	for _, bad := range []string{base + edge, base + agentTLS + strings.ReplaceAll(edge, "/edge/", "/tls/"),
		strings.Replace(base, "token: test", "tokenFile: "+worker, 1) + agentTLS,
		base + strings.Replace(agentTLS, "ca:", "plain: true, ca:", 1),
		base + strings.Replace(agentTLS, "/tls/ca.pem", "/other.pem", 1),
		base + strings.Replace(agentTLS, "/tls/key.pem", "/other/key.pem", 1),
		base + strings.Replace(agentTLS, "[node1, '::1']", "[]", 1),
		base + agentTLS + strings.Replace(edge, "days: 14", "days: 8", 1),
		base + agentTLS + strings.Replace(edge, "days: 14", "days: 826", 1),
	} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatal("invalid renewal config accepted")
		}
	}
}

func TestAutomaticRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ca := newCA(t)
		apiFiles := ca.node(t, "node1", "10.0.0.11")
		edge := ca.node(t, "web.example.com")
		for _, files := range []*TLS{apiFiles, edge} {
			if err := os.Chmod(filepath.Dir(files.Cert), 0700); err != nil {
				t.Fatal(err)
			}
		}
		apiFiles.Renew = &RenewalPolicy{Names: []string{"node1", "10.0.0.11"}, Before: 21, Days: 25}
		c := &Config{
			Servers: []string{"10.0.0.11:4650"}, Token: "test", TLS: apiFiles,
			Ingress: &Listen{TLS: IngressTLS{Cert: edge.Cert, Key: edge.Key,
				Renew: &RenewalPolicy{Names: []string{"web.example.com"}, Before: 21, Days: 25}}},
		}
		tc, err := apiFiles.server()
		if err != nil {
			t.Fatal(err)
		}
		ec, err := c.Ingress.TLS.server()
		if err != nil {
			t.Fatal(err)
		}
		old := certEnds(tc)
		p := newPipes()
		tr, err := c.transport(p.dial)
		if err != nil {
			t.Fatal(err)
		}
		tr.Proxy = nil
		var calls atomic.Int32
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS == nil || r.URL.Path != "/v1/certificates" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer test" {
				t.Error("wrong signer request")
				w.WriteHeader(400)
				return
			}
			var req struct {
				Request string
				Days    int
			}
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.Days != 25 {
				t.Error("bad renewal")
				w.WriteHeader(400)
				return
			}
			if calls.Add(1) == 1 {
				w.WriteHeader(503)
				return
			}
			cert, err := pki.Sign(ca.cert, ca.key, []byte(req.Request), req.Days)
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			json.NewEncoder(w).Encode(map[string]string{"certificate": string(cert)})
		})}
		go serve(srv, p, tc, false)
		defer srv.Close()
		defer tr.CloseIdleConnections()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		logs := make(chan string, 8)
		go c.renewCertificates(ctx, &http.Client{Transport: tr}, func(format string, args ...any) { logs <- fmt.Sprintf(format, args...) })
		checkLogs := func(want string) {
			t.Helper()
			if len(logs) != 2 {
				t.Fatalf("got %d log entries, want two", len(logs))
			}
			first, second := <-logs, <-logs
			if !strings.Contains(first+second, want) {
				t.Fatalf("missing %q in %q, %q", want, first, second)
			}
		}
		synctest.Wait()
		checkLogs("agent certificate renewal failed")
		if calls.Load() != 2 || !certEnds(tc).Equal(old) || !certEnds(ec).After(old) {
			t.Fatal("failed API renewal should not block ingress")
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		checkLogs("agent: renewed")
		if calls.Load() != 3 || !certEnds(tc).After(old) {
			t.Fatal("retry didn't reload the new certificate")
		}
		// Replace all three files with another valid identity. Never send a
		// request on behalf of a local CA that isn't the agent's startup CA.
		newCA(t).issue(t, edge, "web.example.com")
		time.Sleep(11 * time.Hour)
		synctest.Wait()
		if len(logs) != 0 {
			t.Fatal("checked too soon")
		}
		time.Sleep(time.Hour)
		synctest.Wait()
		checkLogs("startup CA")
		if calls.Load() != 3 {
			t.Fatal("requested renewal for another CA")
		}
		cancel()
		synctest.Wait()
		time.Sleep(24 * time.Hour)
		if len(logs) != 0 {
			t.Fatal("renewal continued after cancellation")
		}
	})
}
