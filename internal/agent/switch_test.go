package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// hosts is a network in memory: every address's listener.
type hosts struct {
	mu sync.Mutex
	m  map[string]*pipes
}

func (h *hosts) set(addr string, p *pipes) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if p == nil {
		delete(h.m, addr)
		return
	}
	h.m[addr] = p
}

func (h *hosts) dial(ctx context.Context, network, addr string) (net.Conn, error) {
	h.mu.Lock()
	p := h.m[addr]
	h.mu.Unlock()
	if p == nil {
		return nil, fmt.Errorf("dial %s: connection refused", addr)
	}
	return p.dial(ctx, network, addr)
}

// switching is one server of a cluster that is switching to TLS: Raft,
// the API and the listener, wired as Run wires them.
type switching struct {
	srv  *server.Server
	hs   *http.Server
	tr   *http.Transport
	done chan struct{}
}

func (s *switching) stop() {
	s.hs.Close()
	s.srv.Close()
	s.tr.CloseIdleConnections()
	<-s.done
}

// A running cluster goes from plain HTTP to TLS only, one server at a
// time, and commits a write with every server in every state on the way:
// first each gets its certificate with tls.plain, then each loses plain.
func TestClusterSwitchesToTLS(t *testing.T) {
	const token = "test-token"
	ca := newCA(t)
	net := &hosts{m: map[string]*pipes{}}
	dir := t.TempDir()
	var ids []string
	certs := map[string]*TLS{}
	for i := 1; i <= 3; i++ {
		ip := fmt.Sprintf("10.0.0.%d", 10+i)
		ids = append(ids, ip+":4650")
		certs[ids[i-1]] = ca.node(t, fmt.Sprintf("node%d", i), ip)
	}
	running := map[string]*switching{}
	start := func(id string, cfg *TLS) {
		t.Helper()
		c := &Config{TLS: cfg}
		tr, err := c.transport(net.dial)
		if err != nil {
			t.Fatal(err)
		}
		srv, err := server.New(server.Config{
			ID: id, Peers: ids, Dir: filepath.Join(dir, id), Token: token,
			HTTP: &http.Client{Transport: tr}, Scheme: c.scheme(),
			Tick: 200 * time.Millisecond, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 200 * time.Millisecond,
			Logf: func(f string, a ...any) { t.Logf(id+": "+f, a...) },
		})
		if err != nil {
			t.Fatal(err)
		}
		s := &switching{srv: srv, tr: tr, done: make(chan struct{}), hs: &http.Server{
			Handler: server.Auth(token, srv.Handler()), ReadHeaderTimeout: 5 * time.Second, ErrorLog: log.New(io.Discard, "", 0)}}
		var plain bool
		p := newPipes()
		if cfg == nil {
			go func() { serve(s.hs, p, nil, false); close(s.done) }()
		} else {
			tc, err := cfg.server()
			if err != nil {
				t.Fatal(err)
			}
			plain = cfg.Plain
			go func() { serve(s.hs, p, tc, plain); close(s.done) }()
		}
		net.set(id, p)
		running[id] = s
	}
	stop := func(id string) {
		net.set(id, nil)
		running[id].stop()
		delete(running, id)
	}
	defer func() {
		for id := range running {
			stop(id)
		}
	}()

	// What asks is an agent that hasn't switched (plain HTTP) or one
	// that's done (TLS only), and it asks the server that just changed:
	// a follower passes the write on to the leader and a leader sends it
	// to the others, so the write needs that server's calls out too.
	via := func(id string, cfg *TLS) *api.Client {
		t.Helper()
		c := &Config{TLS: cfg}
		tr, err := c.transport(net.dial)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(tr.CloseIdleConnections)
		return &api.Client{Addrs: []string{c.scheme() + "://" + id}, HTTP: &http.Client{Transport: tr}, Token: token}
	}
	writes := 0
	// write commits one more object and waits until every server has it
	// applied: all three are in the cluster, whatever each speaks.
	write := func(when string, cl *api.Client) {
		t.Helper()
		writes++
		objs, err := spec.ParseYAML([]byte(fmt.Sprintf("kind: Config\nname: c%d\nspec: {data: {k: v}}\n", writes)))
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(20 * time.Second)
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = cl.Do(ctx, http.MethodPost, "/v1/apply", objs, nil)
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: write: %v", when, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
		for {
			err = nil
			var leader string
			for id, s := range running {
				st := s.srv.Raft().Status()
				if st.Role == "leader" {
					leader = id
				}
			}
			if leader == "" {
				err = errors.New("no leader")
			} else {
				want := running[leader].srv.Raft().Status().Commit
				for id, s := range running {
					if st := s.srv.Raft().Status(); st.Applied < want || st.Leader != leader {
						err = fmt.Errorf("%s has applied %d of %d under leader %q, not %q", id, st.Applied, want, st.Leader, leader)
					}
				}
			}
			if err == nil && len(running) == len(ids) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v", when, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	for _, id := range ids {
		start(id, nil)
	}
	write("all plain", via(ids[0], nil))
	for i, id := range ids {
		stop(id)
		both := *certs[id]
		both.Plain = true
		start(id, &both)
		write(fmt.Sprintf("%d of %d take both, asked in the clear", i+1, len(ids)), via(id, nil))
		write(fmt.Sprintf("%d of %d take both, asked in TLS", i+1, len(ids)), via(id, certs[id]))
	}
	for i, id := range ids {
		stop(id)
		start(id, certs[id])
		write(fmt.Sprintf("%d of %d take TLS only", i+1, len(ids)), via(id, certs[id]))
	}

	// And now nothing is said in the clear: a plain request gets no API.
	plainCl := via(ids[0], nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var out any
	if _, err := plainCl.Get(ctx, "/v1/raft", &out); err == nil {
		t.Fatal("a server that takes TLS only answered plain HTTP")
	}
}
