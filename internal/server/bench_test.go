package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// benchServer is one server leading a cluster of 10 nodes with services of
// three instances each and 20 secrets.
func benchServer(b *testing.B, services int) *Server {
	b.Helper()
	ss, _ := cluster(b, 1)
	s, _ := leader(b, ss)
	for i := range 10 {
		hb := node.Heartbeat{Status: spec.NodeStatus{Address: fmt.Sprintf("10.0.0.%d:4647", i+1), IP: fmt.Sprintf("10.0.0.%d", i+1), OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}}}
		if rec := call(b, s, http.MethodPost, fmt.Sprintf("/v1/nodes/node%d/heartbeat", i), tok, hb); rec.Code != 200 {
			b.Fatal(rec.Code, rec.Body)
		}
	}
	var doc strings.Builder
	for i := range 20 {
		fmt.Fprintf(&doc, "kind: Secret\nname: secret%d\nspec:\n  data: {databaseURL: \"postgres://app:hunter2@pg.nothing:5432/app%d\", key: \"0123456789abcdef0123456789abcdef\"}\n---\n", i, i)
	}
	for i := range services {
		fmt.Fprintf(&doc, "kind: Service\nname: svc%d\nspec:\n  replicas: 3\n  run: {exec: \"local/web-%d -listen :${port.http}\"}\n  ports: [http, metrics]\n  env: {MODE: production, DATABASE_URL: \"${secret.secret%d.databaseURL}\"}\n  ready: {http: /healthz, port: http}\n  placement: {spread: node}\n  resources: {cpu: 250, memory: 128}\n---\n", i, i, i%20)
	}
	if rec := call(b, s, http.MethodPost, "/v1/apply", tok, doc.String()); rec.Code != 200 {
		b.Fatal(rec.Code, rec.Body)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		objs, _ := s.store.List(spec.KindInstance, nil)
		if len(objs) == 3*services {
			break
		}
		if time.Now().After(deadline) {
			b.Fatalf("%d instances", len(objs))
		}
		time.Sleep(20 * time.Millisecond)
	}
	return s
}

// serve is one request to h, which a server builds once.
func serve(h http.Handler, method, path, auth string, body any) *httptest.ResponseRecorder {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, path, rd)
	req.Header.Set("Authorization", "Bearer "+auth)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// What every agent asks for after every change, and every 30s without one.
func BenchmarkWatch(b *testing.B) {
	s := benchServer(b, 100)
	h := Auth(tok, s.Handler())
	b.ReportAllocs()
	for b.Loop() {
		rec := serve(h, http.MethodGet, "/v1/watch?kinds=Node,Instance,Secret,Config,Route", tok, nil)
		if rec.Code != 200 {
			b.Fatal(rec.Code)
		}
		b.SetBytes(int64(rec.Body.Len()))
	}
}

// The same with nothing new since the agent's last look.
func BenchmarkWatchUnchanged(b *testing.B) {
	s := benchServer(b, 100)
	h := Auth(tok, s.Handler())
	rec := serve(h, http.MethodGet, "/v1/watch?kinds=Node,Instance,Secret,Config,Route", tok, nil)
	index := rec.Header().Get("X-Nothing-Index")
	b.ReportAllocs()
	for b.Loop() {
		rec := serve(h, http.MethodGet, "/v1/watch?kinds=Node,Instance,Secret,Config,Route&unchanged=1&wait=1ns&index="+index, tok, nil)
		if rec.Code != 200 {
			b.Fatal(rec.Code)
		}
		b.SetBytes(int64(rec.Body.Len()))
	}
}

// A list as the CLI and the UI ask for it.
func BenchmarkListInstances(b *testing.B) {
	s := benchServer(b, 100)
	h := Auth(tok, s.Handler())
	b.ReportAllocs()
	for b.Loop() {
		rec := serve(h, http.MethodGet, "/v1/objects/Instance", tok, nil)
		if rec.Code != 200 {
			b.Fatal(rec.Code, rec.Body)
		}
		b.SetBytes(int64(rec.Body.Len()))
	}
}

// A heartbeat that changes nothing: what every node sends every few seconds.
func BenchmarkHeartbeatUnchanged(b *testing.B) {
	s := benchServer(b, 10)
	h := Auth(tok, s.Handler())
	hb := node.Heartbeat{Status: spec.NodeStatus{Address: "10.0.0.1:4647", IP: "10.0.0.1", OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}}}
	b.ReportAllocs()
	for b.Loop() {
		if rec := serve(h, http.MethodPost, "/v1/nodes/node0/heartbeat", tok, hb); rec.Code != 200 {
			b.Fatal(rec.Code, rec.Body)
		}
	}
}

// The first watch after one instance's status changed: what a server
// does once for every change before its agents all ask.
func BenchmarkWatchAfterChange(b *testing.B) {
	s := benchServer(b, 100)
	h := Auth(tok, s.Handler())
	objs, _ := s.store.List(spec.KindInstance, nil)
	name := objs[42].Name
	n := 0
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		n++
		st, _ := json.Marshal(spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, Restarts: n})
		if _, err := s.apply(context.Background(), &store.Batch{Ops: []store.Op{store.Status(spec.KindInstance, name, st)}}); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if rec := serve(h, http.MethodGet, "/v1/watch?kinds=Node,Instance,Secret,Config,Route", tok, nil); rec.Code != 200 {
			b.Fatal(rec.Code)
		}
	}
}

// A scrape of /v1/metrics.
func BenchmarkMetrics(b *testing.B) {
	s := benchServer(b, 100)
	h := Auth(tok, s.Handler())
	b.ReportAllocs()
	for b.Loop() {
		if rec := serve(h, http.MethodGet, "/v1/metrics", tok, nil); rec.Code != 200 {
			b.Fatal(rec.Code, rec.Body)
		}
	}
}

// An agent saying of an instance what the servers already have, as it
// does when a probe passes again or a node comes back.
func BenchmarkStatusUnchanged(b *testing.B) {
	s := benchServer(b, 100)
	h := Auth(tok, s.Handler())
	objs, _ := s.store.List(spec.KindInstance, nil)
	in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](objs[42])
	if err != nil {
		b.Fatal(err)
	}
	ups := []node.StatusUpdate{{Name: in.Name, UID: in.UID, Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}}}
	path := "/v1/nodes/" + in.Spec.Node + "/status"
	if rec := serve(h, http.MethodPost, path, tok, ups); rec.Code != 200 {
		b.Fatal(rec.Code, rec.Body)
	}
	b.ReportAllocs()
	for b.Loop() {
		if rec := serve(h, http.MethodPost, path, tok, ups); rec.Code != 200 {
			b.Fatal(rec.Code, rec.Body)
		}
	}
}

// Patroni reading its cluster's keys through the etcd gateway, as a user.
func BenchmarkEtcdRange(b *testing.B) {
	ss, _ := cluster(b, 1)
	s, _ := leader(b, ss)
	if rec := call(b, s, "POST", "/v1/apply", tok, "kind: Secret\nname: users\nspec: {data: {patroni: pw}}\n"); rec.Code != 200 {
		b.Fatal(rec.Code, rec.Body)
	}
	g := s.EtcdHandler(EtcdConfig{Users: "users"})
	post := func(auth, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, req)
		if rec.Code != 200 {
			b.Fatal(path, rec.Code, rec.Body)
		}
		return rec
	}
	var auth struct {
		Token string `json:"token"`
	}
	json.Unmarshal(post("", "/v3/auth/authenticate", `{"name":"patroni","password":"pw"}`).Body.Bytes(), &auth)
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	for _, k := range []string{"config", "leader", "status", "members/pg-0", "members/pg-1", "members/pg-2", "initialize", "failover", "history", "sync"} {
		post(auth.Token, "/v3/kv/put", `{"key":"`+b64("/service/pg/"+k)+`","value":"`+b64(strings.Repeat("x", 300))+`"}`)
	}
	body := `{"key":"` + b64("/service/pg/") + `","range_end":"` + b64("/service/pg0") + `"}`
	b.ReportAllocs()
	for b.Loop() {
		post(auth.Token, "/v3/kv/range", body)
	}
}

// One change as an agent takes it in: the server's answer, and the
// agent's reading of it into the objects it works from. full is every
// object again, delta the one that changed.
func BenchmarkWatchRoundTrip(b *testing.B) {
	for _, mode := range []string{"full", "delta"} {
		b.Run(mode, func(b *testing.B) {
			s := benchServer(b, 100)
			h := Auth(tok, s.Handler())
			objs, _ := s.store.List(spec.KindInstance, nil)
			name := objs[0].Name
			const path = "/v1/watch?kinds=Node,Instance,Secret,Config,Route"
			var have node.Watch
			if err := json.Unmarshal(serve(h, http.MethodGet, path, tok, nil).Body.Bytes(), &have); err != nil {
				b.Fatal(err)
			}
			bytesOut := 0
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				b.StopTimer()
				st, _ := json.Marshal(spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, Restarts: i})
				if _, err := s.apply(context.Background(), &store.Batch{Ops: []store.Op{store.Status(spec.KindInstance, name, st)}}); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
				q := fmt.Sprintf("%s&unchanged=1&index=%d&wait=1ms", path, have.Index)
				if mode == "delta" {
					q += "&delta=1"
				}
				rec := serve(h, http.MethodGet, q, tok, nil)
				bytesOut += rec.Body.Len()
				var w node.Watch
				if err := json.Unmarshal(rec.Body.Bytes(), &w); err != nil {
					b.Fatal(err)
				}
				if w.Delta {
					all, ok := w.Merge(have.Objects)
					if !ok {
						b.Fatal("the delta doesn't fit")
					}
					w.Objects = all
				} else if mode == "delta" {
					b.Fatal("no delta")
				}
				have = w
			}
			b.ReportMetric(float64(bytesOut)/float64(b.N), "bytes/watch")
		})
	}
}

// What a Prometheus or vmagent asks for every 30s: of 330 instances, 30
// are scraped.
func BenchmarkTargets(b *testing.B) {
	s := benchServer(b, 100)
	var doc strings.Builder
	for i := range 10 {
		fmt.Fprintf(&doc, "kind: Service\nname: scraped%d\nlabels: {metrics: metrics, metricsPath: m}\nspec:\n  replicas: 3\n  run: {exec: \"local/web -listen :${port.http}\"}\n  ports: [http, metrics]\n  placement: {spread: node}\n---\n", i)
	}
	if rec := call(b, s, http.MethodPost, "/v1/apply", tok, doc.String()); rec.Code != 200 {
		b.Fatal(rec.Code, rec.Body)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		objs, _ := s.store.List(spec.KindInstance, nil)
		if len(objs) == 330 {
			for _, o := range objs {
				if !strings.HasPrefix(o.Owner, "Service/scraped") {
					continue
				}
				in, _ := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
				ups := []node.StatusUpdate{{Name: in.Name, UID: in.UID, Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, Roles: []string{"primary"}}}}
				if rec := call(b, s, http.MethodPost, "/v1/nodes/"+in.Spec.Node+"/status", tok, ups); rec.Code != 200 {
					b.Fatal(rec.Code, rec.Body)
				}
			}
			break
		}
		if time.Now().After(deadline) {
			b.Fatalf("%d instances", len(objs))
		}
		time.Sleep(20 * time.Millisecond)
	}
	h := Auth(tok, s.Handler())
	rec := serve(h, http.MethodGet, "/v1/targets?nodes=9100", tok, nil)
	if n := strings.Count(rec.Body.String(), `"nothing_instance"`); n != 30 {
		b.Fatalf("%d scraped: %s", n, rec.Body)
	}
	b.ReportAllocs()
	for b.Loop() {
		if rec := serve(h, http.MethodGet, "/v1/targets?nodes=9100", tok, nil); rec.Code != 200 {
			b.Fatal(rec.Code, rec.Body)
		}
	}
}
