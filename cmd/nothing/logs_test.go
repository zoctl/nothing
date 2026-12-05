package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// streamTransport answers with a handler as it writes, so a follow
// streams.
type streamTransport struct{ h http.Handler }

type pipeWriter struct {
	hdr  http.Header
	pw   *io.PipeWriter
	code chan int
	once sync.Once
}

func (w *pipeWriter) Header() http.Header { return w.hdr }
func (w *pipeWriter) WriteHeader(c int)   { w.once.Do(func() { w.code <- c }) }
func (w *pipeWriter) Write(p []byte) (int, error) {
	w.WriteHeader(200)
	return w.pw.Write(p)
}
func (w *pipeWriter) Flush() {}

func (t streamTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	pr, pw := io.Pipe()
	w := &pipeWriter{hdr: http.Header{}, pw: pw, code: make(chan int, 1)}
	go func() {
		t.h.ServeHTTP(w, r)
		w.WriteHeader(200)
		pw.Close()
	}()
	return &http.Response{StatusCode: <-w.code, Header: w.hdr, Body: pr, Request: r}, nil
}

// logCluster has instances and their logs; a follow writes each log's
// "later" once a test says so.
type logCluster struct {
	mu    sync.Mutex
	ins   []*spec.Object
	logs  map[string]string
	later chan struct{}
	asked []string
}

func (lc *logCluster) client() *api.Client {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lc.mu.Lock()
		lc.asked = append(lc.asked, r.URL.Path+"?"+r.URL.RawQuery)
		ins, logs := lc.ins, lc.logs
		lc.mu.Unlock()
		if r.URL.Path == "/v1/objects/Instance" {
			json.NewEncoder(w).Encode(ins)
			return
		}
		name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/instances/"), "/logs")
		text, ok := logs[name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":"no logs"}`)
			return
		}
		lines := strings.SplitAfter(text, "\n")
		if lines[len(lines)-1] == "" {
			lines = lines[:len(lines)-1]
		}
		if n := r.URL.Query().Get("lines"); n != "" {
			var k int
			fmt.Sscan(n, &k)
			lines = lines[max(0, len(lines)-k):]
		}
		io.WriteString(w, strings.Join(lines, ""))
		if r.URL.Query().Get("follow") == "" {
			return
		}
		select {
		case <-lc.later:
			fmt.Fprintf(w, "%s later\n", name)
		case <-r.Context().Done():
		}
		<-r.Context().Done()
	})
	return &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: streamTransport{h}}}
}

func newLogCluster() *logCluster {
	return &logCluster{
		ins: []*spec.Object{
			obj(spec.KindInstance, "web-0", "Service/web", `{"node":"n1"}`, `{"phase":"running"}`),
			obj(spec.KindInstance, "web-1", "Service/web", `{"node":"n1"}`, `{"phase":"running"}`),
			obj(spec.KindInstance, "db-0", "Service/db", `{"node":"n1"}`, `{"phase":"running"}`),
			obj(spec.KindInstance, "batch-0", "Job/batch", `{"node":"n1"}`, `{"phase":"succeeded"}`),
		},
		logs: map[string]string{
			"web-0":   "w0 a\nw0 b\nw0 c\n",
			"web-1":   "w1 a\nw1 b",
			"db-0":    "d a\n",
			"batch-0": "done\n",
		},
		later: make(chan struct{}),
	}
}

func runLogs(t *testing.T, lc *logCluster, args ...string) (string, string) {
	t.Helper()
	var out, errs bytes.Buffer
	if err := logs(context.Background(), &out, &errs, lc.client(), args); err != nil {
		t.Fatalf("logs %q: %v", args, err)
	}
	return out.String(), errs.String()
}

func TestLogs(t *testing.T) {
	lc := newLogCluster()
	// A name: its log as it is.
	if out, _ := runLogs(t, lc, "web-0"); out != "w0 a\nw0 b\nw0 c\n" {
		t.Errorf("one: %q", out)
	}
	if out, _ := runLogs(t, lc, "web-0", "-n", "1"); out != "w0 c\n" {
		t.Errorf("one -n 1: %q", out)
	}
	// None: every live instance, by name, each line after it.
	want := "db-0  │ d a\n" +
		"web-0 │ w0 a\nweb-0 │ w0 b\nweb-0 │ w0 c\n" +
		"web-1 │ w1 a\nweb-1 │ w1 b\n"
	if out, _ := runLogs(t, lc); out != want {
		t.Errorf("all:\n%s", out)
	}
	if out, _ := runLogs(t, lc, "-n", "1", "^web"); out != "web-0 │ w0 c\nweb-1 │ w1 b\n" {
		t.Errorf("regexp -n 1:\n%s", out)
	}
	if out, _ := runLogs(t, lc, "-a", "batch|db"); !strings.Contains(out, "batch-0 │ done") || !strings.Contains(out, "db-0    │ d a") {
		t.Errorf("-a:\n%s", out)
	}
	var out bytes.Buffer
	if err := logs(context.Background(), &out, io.Discard, lc.client(), []string{"nope"}); err == nil || !strings.Contains(err.Error(), "no live instances match nope") {
		t.Errorf("no match: %v", err)
	}
	if err := logs(context.Background(), &out, io.Discard, lc.client(), []string{"web-("}); err == nil {
		t.Error("a bad regexp passed")
	}
}

// syncBuf is a buffer two goroutines can share.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func TestLogsFollow(t *testing.T) {
	old := logsEvery
	logsEvery = 20 * time.Millisecond
	defer func() { logsEvery = old }()
	lc := newLogCluster()
	ctx, cancel := context.WithCancel(context.Background())
	var out syncBuf
	done := make(chan error, 1)
	go func() { done <- logs(ctx, &out, io.Discard, lc.client(), []string{"-f", "-n", "1", "web"}) }()
	wait := func(what string) {
		t.Helper()
		for start := time.Now(); !strings.Contains(out.String(), what); {
			if time.Since(start) > 5*time.Second {
				cancel()
				<-done
				t.Fatalf("no %q in\n%s", what, out.String())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	wait("web-0 │ w0 c\n")
	if strings.Contains(out.String(), "w0 b") || strings.Contains(out.String(), "d a") || strings.Contains(out.String(), "w1 b") {
		t.Errorf("more than asked:\n%s", out.String())
	}
	// A new instance comes along: all of its log.
	lc.mu.Lock()
	lc.ins = append(lc.ins, obj(spec.KindInstance, "web-2", "Service/web", `{"node":"n1"}`, `{"phase":"running"}`))
	lc.logs = map[string]string{"web-0": lc.logs["web-0"], "web-1": lc.logs["web-1"], "web-2": "w2 a\nw2 b\n"}
	lc.mu.Unlock()
	wait("web-2 │ w2 a\nweb-2 │ w2 b\n")
	close(lc.later)
	wait("web-0 │ web-0 later\n")
	// A line still being written waits for its end.
	wait("web-1 │ w1 bweb-1 later\n")
	wait("web-2 │ web-2 later\n")
	cancel()
	if err := <-done; err != nil {
		t.Error(err)
	}
	// Every follow asked once: none restarted.
	n := 0
	for _, a := range lc.asked {
		if strings.Contains(a, "follow=1") {
			n++
		}
	}
	if n != 3 {
		t.Errorf("%d follows: %q", n, lc.asked)
	}
}
