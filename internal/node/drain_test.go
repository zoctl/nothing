package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/ingress"
	"github.com/zoctl/nothing/internal/spec"
)

func drainingService() *spec.Instance {
	in := protectedService()
	in.Spec.Template.Partition = nil
	in.Spec.Template.Stop = &spec.StopPolicy{Drain: spec.Duration(5 * time.Second)}
	return in
}

func TestServiceDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := &partitionRuntime{Runtime: ExecRuntime()}
		finish := make(chan struct{})
		router := ingress.New(ingress.Config{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-finish:
				w.WriteHeader(204)
			case <-r.Context().Done():
				w.WriteHeader(500)
			}
		})}})
		get := func() int {
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest("GET", "http://app.example.com/", nil))
			return w.Code
		}
		z := dns.New("", 0)
		answers := func() byte {
			q := []byte("\x00\x01\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x03app\x07nothing\x00\x00\x01\x00\x01")
			return z.Handle(q, true)[7]
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		a := New(Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{rt}, Zone: z, OnSync: router.Update})
		in := drainingService()
		in.Spec.Template.Ports = []spec.Port{{Name: "http"}}
		in.Spec.Ports = map[string]int{"http": 20000}
		n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n1"}, Status: spec.NodeStatus{Ready: true, IP: "10.0.0.1"}}
		route := &spec.Route{Meta: spec.Meta{Kind: spec.KindRoute, Name: "web"}, Spec: spec.RouteSpec{Host: "app.example.com", Service: "app", Port: "http"}}
		sync := func() {
			in.Version++
			a.sync(ctx, []*spec.Object{n.Object(), route.Object(), in.Object()})
			synctest.Wait()
		}
		sync()
		r := a.runners[in.Name]
		r.set(func(st *spec.InstanceStatus) { st.Roles = []string{"primary"} })
		before := a.dirty[in.Name].Status
		in.Status = before
		sync()
		if !before.Ready || answers() != 1 {
			t.Fatal("not serving before stop")
		}
		result := make(chan int, 1)
		go func() { result <- get() }()
		synctest.Wait()
		if len(result) != 0 {
			t.Fatal("request did not reach the backend")
		}
		in.Spec.Desired, in.Spec.Reason = spec.DesiredStop, "scaled down"
		sync() // The watch still has Ready, but DNS and ingress must stop using it.
		r.restart(r.tasks["main"], in, "late probe")
		a.report(in.Name, in.UID, before)
		st := a.dirty[in.Name].Status
		if st.Ready || len(st.Roles) != 0 || st.Phase != spec.PhaseRunning || st.Message != "draining: scaled down" || !st.ReadySince.IsZero() {
			t.Fatalf("during drain: %+v", st)
		}
		if answers() != 0 || get() != 503 {
			t.Fatal("still accepting new requests")
		}
		time.Sleep(2 * time.Second)
		in.Status = st
		sync()
		close(finish)
		if code := <-result; code != 204 {
			t.Fatalf("in-flight request: %d", code)
		}
		time.Sleep(3*time.Second - time.Nanosecond)
		synctest.Wait()
		if rt.stops.Load() != 0 {
			t.Fatal("stopped early")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		a.report(in.Name, in.UID, st) // a copy made mid-drain, queued after stop
		if st := a.dirty[in.Name].Status; rt.stops.Load() != 1 || st.Phase != spec.PhaseStopped || st.Message != "scaled down" {
			t.Fatalf("after drain: %+v", st)
		}
	})
}

func TestServiceDrainInterrupted(t *testing.T) {
	for _, event := range []string{"shutdown", "deleted", "lost", "exit", "unready", "disabled"} {
		t.Run(event, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				rt := &partitionRuntime{Runtime: ExecRuntime()}
				a := New(Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{rt}})
				in := drainingService()
				if event == "disabled" {
					in.Spec.Template.Stop = nil
				}
				sync := func() { in.Version++; a.sync(ctx, []*spec.Object{in.Object()}); synctest.Wait() }
				sync()
				r := a.runners[in.Name]
				if event == "unready" {
					r.set(func(st *spec.InstanceStatus) { st.Ready = false })
				}
				in.Status = a.dirty[in.Name].Status
				in.Spec.Desired = spec.DesiredStop
				sync()
				var want int32 = 1
				switch event {
				case "shutdown":
					cancel()
				case "deleted":
					a.sync(ctx, nil)
				case "lost":
					in.Status.Phase = spec.PhaseLost
					sync()
				case "exit":
					close(r.tasks["main"].h.exited)
					want = 0
				}
				synctest.Wait()
				select {
				case <-r.done:
				default:
					t.Fatal("still waiting for the drain delay")
				}
				if rt.stops.Load() != want || rt.starts.Load() != 1 {
					t.Fatalf("starts %d, stops %d", rt.starts.Load(), rt.stops.Load())
				}
			})
		})
	}
}

func TestServiceDrainShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFakeAPI()
		in := drainingService()
		f.put(in.Object())
		rt := &partitionRuntime{Runtime: ExecRuntime()}
		a := New(Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{rt},
			API: &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{f}}},
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- a.Run(ctx) }()
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if !f.get(in.Name).Ready {
			t.Fatal("not running")
		}
		in.Spec.Desired, in.Spec.Reason = spec.DesiredStop, "scaled down"
		f.put(in.Object())
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if st := f.get(in.Name); st.Ready || st.Phase != spec.PhaseRunning {
			t.Fatalf("not draining: %+v", st)
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("shutdown blocked on drain")
		}
		if st := f.get(in.Name); st.Phase != spec.PhaseStopped || st.Message != "scaled down" || rt.stops.Load() != 1 {
			t.Fatalf("stop not acknowledged: %+v", st)
		}
	})
}
