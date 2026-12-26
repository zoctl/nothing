package node

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/dns"
	"github.com/zoctl/nothing/internal/spec"
)

func TestEndpointWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls, updates := 0, 0
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			q := r.URL.Query()
			if q.Get("bootstrap") != "1" {
				t.Errorf("not a leader watch: %v", r.URL)
			}
			switch calls {
			case 1, 3:
				if q.Get("index") != "0" {
					t.Errorf("not full: %v", r.URL)
				}
				time.Sleep(time.Second)
				n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n"}}
				in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "i"}}
				json.NewEncoder(w).Encode(Watch{Index: 10, Objects: []*spec.Object{n.Object(), in.Object()}})
			case 2:
				if q.Get("wait") != "5s" || q.Get("index") != "10" {
					t.Errorf("poll: %v", r.URL)
				}
				time.Sleep(5 * time.Second)
				json.NewEncoder(w).Encode(Watch{Index: 10, Unchanged: true})
			default:
				<-r.Context().Done()
			}
		})
		a := New(Config{Name: "reader", DataDir: t.TempDir(), Runtimes: []Runtime{},
			API: &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{h}}},
			OnEndpoints: func(nodes []*spec.Node, ins []*spec.Instance, confirmed time.Time) {
				if len(nodes) != 1 || len(ins) != 1 || confirmed.Sub(start) != time.Duration(updates)*6*time.Second {
					t.Errorf("update %d: %d nodes, %d instances, confirmed at %s", updates, len(nodes), len(ins), confirmed.Sub(start))
				}
				updates++
			},
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go a.watch(ctx, ctx)
		time.Sleep(8 * time.Second)
		synctest.Wait()
		if calls != 4 || updates != 2 {
			t.Fatalf("%d calls, %d updates", calls, updates)
		}
	})
}

func TestSingleRoleWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		z := dns.New("", 0, "primary.pg")
		n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: "n"}, Status: spec.NodeStatus{IP: "10.0.0.1", Ready: true}}
		in := &spec.Instance{
			Meta:   spec.Meta{Kind: spec.KindInstance, Name: "pg-0", Owner: "Service/pg"},
			Spec:   spec.InstanceSpec{Node: "n", Desired: spec.DesiredRun},
			Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true, Roles: []string{"primary"}},
		}
		full := Watch{Index: 10, Objects: []*spec.Object{n.Object(), in.Object()}}
		var calls int
		h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			q := r.URL.Query()
			if q.Get("bootstrap") != "1" {
				t.Errorf("not a leader watch: %v", r.URL)
			}
			out := full
			switch calls {
			case 1:
			case 2:
				if q.Get("index") != "10" || q.Get("wait") != "5s" {
					t.Errorf("long poll %v", r.URL)
				}
				time.Sleep(5 * time.Second)
				out = Watch{Index: 11, Delta: true}
			case 3:
				if q.Get("index") != "0" {
					t.Errorf("not a full view: %v", r.URL)
				}
				// A view behind the wakeup index can't renew the role.
			case 4:
				time.Sleep(10 * time.Second)
				out.Index = 11
			default:
				<-r.Context().Done()
				return
			}
			json.NewEncoder(w).Encode(out)
		})
		a := New(Config{Name: "reader", DataDir: t.TempDir(), Zone: z, Runtimes: []Runtime{},
			API: &api.Client{Addrs: []string{"http://api"}, HTTP: &http.Client{Transport: handlerTransport{h}}},
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go a.watch(ctx, ctx)
		check := func(want int) {
			t.Helper()
			synctest.Wait()
			q := []byte("\x00\x01\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x07primary\x02pg\x07nothing\x00\x00\x01\x00\x01")
			msg := z.Handle(q, true)
			if int(msg[3]&15) != want || (msg[7] == 1) != (want == 0) {
				t.Fatalf("after %d watches: %x, want code %d", calls, msg, want)
			}
		}
		check(0)
		time.Sleep(15 * time.Second)
		check(2)
		time.Sleep(2 * time.Second)
		check(0)
		time.Sleep(5 * time.Second)
		check(2) // the ten seconds waiting for the reply count too
	})
}
