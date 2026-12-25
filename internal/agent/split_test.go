package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
)

func TestInstalledProbe(t *testing.T) {
	dir := t.TempDir()
	path, control := filepath.Join(dir, "nothing"), filepath.Join(dir, "version")
	install := func(name string) os.FileInfo {
		t.Helper()
		src := filepath.Join(dir, name)
		if err := os.WriteFile(src, []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
		// Keep earlier binaries around as a running process would.
		if err := os.Link(src, path+".new"); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".new", path); err != nil {
			t.Fatal(err)
		}
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return fi
	}
	probe := installedProbe(path, install("v1"), "v1", control)
	check := func(label, want string) {
		t.Helper()
		if got := probe(label); got != want {
			t.Fatalf("installed with control %q: got %q, want %q", label, got, want)
		}
	}
	check("supervisor-only", "v1")
	next := install("v2")
	check("v2", "") // old control only wrote a label
	if err := os.WriteFile(control+".id", []byte(binaryStamp(next, "v2")), 0600); err != nil {
		t.Fatal(err)
	}
	check("v2", "v2")
	check("v3", "")
	check("supervisor-only", "")
	install("v3")
	check("v2", "")
}

func TestSupervisorProxy(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "s")
	ln, err := listenSupervisor(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/agent/top" || r.Header.Get("Authorization") != "" {
			t.Error("bad callback")
		}
		w.WriteHeader(204)
	})}
	defer srv.Close()
	go srv.Serve(ln)
	h := (&Config{Token: "test"}).handler(nil, supervisorProxy(path), http.NotFoundHandler())
	for tok, want := range map[string]int{"bad": 401, "test": 204} {
		req := httptest.NewRequest("GET", "/v1/agent/top", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("got %d, want %d", w.Code, want)
		}
	}
}

// Hold preparation open so we can observe the supervisor stopping it without
// a container engine or a real clock.
type splitRuntime struct {
	node.Runtime
	pulls, stops atomic.Int32
}

func (rt *splitRuntime) Pull(ctx context.Context, _ string) (bool, error) {
	rt.pulls.Add(1)
	<-ctx.Done()
	rt.stops.Add(1)
	return false, ctx.Err()
}

type splitTransport struct{ http.Handler }

func (tr splitTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	tr.ServeHTTP(w, r)
	return w.Result(), nil
}

func TestSplitPartition(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		version := filepath.Join(dir, "version")
		rt := &splitRuntime{Runtime: node.Containerd("ctr", "test")}
		in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "app-0", UID: 1, Version: 2},
			Spec: spec.InstanceSpec{Node: "n1", Desired: spec.DesiredRun, Restart: spec.RestartAlways,
				Template: spec.Template{Run: spec.Run{Image: "app"}, Partition: &spec.PartitionPolicy{StopAfter: spec.Duration(4 * time.Second)}}}}
		var reported atomic.Value
		var confirmations int
		mux := http.NewServeMux()
		mux.HandleFunc("POST /v1/nodes/n1/heartbeat", func(w http.ResponseWriter, r *http.Request) {
			var beat node.Heartbeat
			if err := json.NewDecoder(r.Body).Decode(&beat); err != nil {
				t.Error(err)
			}
			if beat.Status.SupervisorVersion != "v1" {
				t.Errorf("supervisor version = %q", beat.Status.SupervisorVersion)
			}
			reported.Store(beat.Status.Version)
		})
		mux.HandleFunc("POST /v1/nodes/n1/status", func(http.ResponseWriter, *http.Request) {})
		mux.HandleFunc("GET /v1/watch", func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if q.Get("bootstrap") != "1" {
				t.Error("supervisor didn't ask the leader")
			}
			if confirmations == 2 {
				<-r.Context().Done()
				return
			}
			if q.Get("index") != "0" {
				time.Sleep(time.Second)
				json.NewEncoder(w).Encode(node.Watch{Index: 2, Unchanged: true})
				return
			}
			confirmations++
			json.NewEncoder(w).Encode(node.Watch{Index: 2, Objects: []*spec.Object{in.Object()}})
		})
		supervisor := node.New(node.Config{Name: "n1", DataDir: dir, Version: "v1", ControlVersion: version,
			HeartbeatEvery: 500 * time.Millisecond, Runtimes: []node.Runtime{rt},
			API: &api.Client{Addrs: []string{"http://server"}, HTTP: &http.Client{Transport: splitTransport{mux}}}})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- supervisor.Run(ctx) }()
		defer func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}()

		// A second leader confirmation at 1s keeps the run past 4s even
		// without local control. Bringing control back can't renew it.
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if reported.Load() != "supervisor-only" || rt.pulls.Load() != 1 || rt.stops.Load() != 0 {
			t.Fatalf("without control: version=%v pulls=%d stops=%d", reported.Load(), rt.pulls.Load(), rt.stops.Load())
		}
		if err := os.WriteFile(version, []byte("v2"), 0600); err != nil {
			t.Fatal(err)
		}
		control := (&Config{Token: "test"}).handler(nil, supervisor.Handler(), http.NotFoundHandler())
		req := httptest.NewRequest("POST", "/v1/agent/gc?dry=1", nil)
		req.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		control.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatalf("callback: %d", w.Code)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if reported.Load() != "v2" || rt.pulls.Load() != 1 || rt.stops.Load() != 1 {
			t.Fatalf("without watches: version=%v pulls=%d stops=%d", reported.Load(), rt.pulls.Load(), rt.stops.Load())
		}
	})
}
