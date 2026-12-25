package node

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// A run that stays up until signalled, with no real processes or clocks.
type partitionRuntime struct {
	Runtime
	cleanup       chan struct{}
	starts, stops atomic.Int32
}

func (rt *partitionRuntime) Cleanup(string, string) {
	if rt.cleanup != nil {
		<-rt.cleanup
	}
}

func (rt *partitionRuntime) Start(*launch) (*handle, error) {
	rt.starts.Add(1)
	exited := make(chan struct{})
	return &handle{exited: exited, signal: func(syscall.Signal) error {
		rt.stops.Add(1)
		close(exited)
		return nil
	}}, nil
}

func protectedService() *spec.Instance {
	return &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "app-0", Owner: "Service/app", UID: 7, Version: 8},
		Spec: spec.InstanceSpec{Node: "n1", Generation: 1, Desired: spec.DesiredRun, Restart: spec.RestartAlways,
			Template: spec.Template{Run: spec.Run{Exec: "app"}, Partition: &spec.PartitionPolicy{StopAfter: spec.Duration(8 * time.Second)}}}}
}

func TestPartitionDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := &partitionRuntime{Runtime: ExecRuntime()}
		a := New(Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{rt}})
		ctx, cancel := context.WithCancel(t.Context())
		defer func() { cancel(); a.wg.Wait() }()
		in := protectedService()
		in.Spec.Template.Offline = true
		if a.offline(in) {
			t.Fatal("conflicting cache entry allowed")
		}
		in.Spec.Template.Offline = false
		objs := []*spec.Object{in.Object()}
		a.sync(ctx, objs)
		a.syncFrom(ctx, objs, time.Now().Add(-8*time.Second))
		if len(a.runners) != 0 {
			t.Fatal("started from cache or a late answer")
		}
		a.syncFrom(ctx, objs, time.Now())
		synctest.Wait()
		if rt.starts.Load() != 1 {
			t.Fatal("no start")
		}
		time.Sleep(5 * time.Second)
		// Only three seconds of this request's eight remain on receipt.
		a.syncFrom(ctx, objs, time.Now().Add(-3*time.Second))
		time.Sleep(4 * time.Second)
		a.sync(ctx, objs)
		synctest.Wait()
		if rt.stops.Load() != 0 {
			t.Fatal("didn't extend on leader confirmation")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if rt.stops.Load() != 1 || a.dirty[in.Name].Status.Ready {
			t.Fatal("cached sync extended deadline or left it ready")
		}
		a.sync(ctx, objs)
		synctest.Wait()
		if rt.starts.Load() != 1 {
			t.Fatal("restarted on cached assignment")
		}
		a.syncFrom(ctx, objs, time.Now())
		synctest.Wait()
		if rt.starts.Load() != 2 {
			t.Fatal("fresh assignment didn't restart")
		}
	})
}

// A rollout can request a stop while the supervisor is out of touch. Only
// that request, not expiry itself, should give the controller a terminal status.
func TestPartitionStopAfterExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := &partitionRuntime{Runtime: ExecRuntime()}
		a := New(Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{rt}})
		in := protectedService()
		objs := []*spec.Object{in.Object()}
		a.syncFrom(t.Context(), objs, time.Now())
		synctest.Wait()
		a.mu.Lock()
		before := a.dirty[in.Name].Status
		a.mu.Unlock()
		if !before.Ready {
			t.Fatal("not ready before expiry")
		}
		time.Sleep(8 * time.Second)
		a.wg.Wait()
		// A probe can copy the old status just before expiry and queue
		// it after the timer has withdrawn readiness.
		a.report(in.Name, in.UID, before)
		a.sync(t.Context(), objs)
		if st := a.dirty[in.Name].Status; st.Ready || st.Terminal() {
			t.Fatalf("after expiry: %+v", st)
		}
		in.Version++
		in.Spec.Desired, in.Spec.Reason = spec.DesiredStop, "replaced"
		in.Status = before
		a.syncFrom(t.Context(), []*spec.Object{in.Object()}, time.Now())
		if st := a.dirty[in.Name].Status; st.Phase != spec.PhaseStopped || st.Ready || st.Finished.IsZero() {
			t.Fatalf("after stop request: %+v", st)
		}
	})
}

func TestPartitionDuringCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := &partitionRuntime{Runtime: ExecRuntime(), cleanup: make(chan struct{})}
		a := New(Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{rt}})
		a.syncFrom(t.Context(), []*spec.Object{protectedService().Object()}, time.Now())
		synctest.Wait()
		time.Sleep(9 * time.Second)
		synctest.Wait()
		close(rt.cleanup)
		a.wg.Wait()
		if rt.starts.Load() != 0 {
			t.Fatal("started after timeout while preparing")
		}
	})
}

func TestPartitionWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rt := &partitionRuntime{Runtime: ExecRuntime()}
		in := protectedService()
		ordinary := protectedService()
		ordinary.Name, ordinary.UID, ordinary.Spec.Template.Partition = "other-0", 6, nil
		full := Watch{Index: 10, Objects: []*spec.Object{in.Object(), ordinary.Object()}}
		var calls atomic.Int32
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			q := r.URL.Query()
			if (q.Get("bootstrap") == "1") != (n != 2) {
				t.Errorf("watch %d: %s", n, r.URL)
			}
			out := full
			switch n {
			case 1: // bootstrap, no protected work yet
				out = Watch{Index: 9, Objects: full.Objects[1:]}
			case 2: // follower discovers the assignment
			case 3:
				if q.Get("index") != "0" {
					t.Error("blocking confirmation")
				}
				out.Index = 9 // even past StaleFor, never trust a regression
			case 4: // first full leader confirmation
			case 5:
				if q.Get("wait") != "2s" {
					t.Errorf("unexpected wait: %s", r.URL)
				}
				time.Sleep(2 * time.Second)
				out = Watch{Index: 10, Unchanged: true}
			case 6:
				out = Watch{Index: 10, Unchanged: true} // not a full confirmation
			case 7:
				out.Delta = true
			case 8, 9:
				out.Index = 9
			default:
				<-r.Context().Done()
				return
			}
			json.NewEncoder(w).Encode(out)
		})
		a := New(Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{rt}, StaleFor: time.Millisecond,
			API: &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{h}}}})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); a.watch(ctx, ctx) }()
		defer func() { cancel(); <-done; a.wg.Wait() }()
		synctest.Wait()
		if calls.Load() != 3 || rt.starts.Load() != 1 {
			t.Fatalf("follower or regressed watch started protected service: calls=%d starts=%d", calls.Load(), rt.starts.Load())
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if rt.starts.Load() != 2 {
			t.Fatal("no start from leader")
		}
		time.Sleep(11 * time.Second)
		synctest.Wait()
		if rt.starts.Load() != 2 || rt.stops.Load() != 1 || a.runners[ordinary.Name].isStopped() {
			t.Fatalf("calls=%d starts=%d stops=%d", calls.Load(), rt.starts.Load(), rt.stops.Load())
		}
	})
}
