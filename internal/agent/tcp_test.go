package agent

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestTCPConfig(t *testing.T) {
	const base = "advertise: a:1\nservers: [a:1]\ntoken: x\ntcpRoutes:\n"
	const row = "  - {listen: '127.0.0.1:15432', service: pg, port: sql, singleRole: primary, closeOnRoleLoss: true, maxConnections: 10, maxAge: 2h}\n"
	c, err := Parse([]byte(base + row + strings.Replace(row, "127.0.0.1", "[::1]", 1)))
	if err != nil || len(c.TCPRoutes) != 2 || c.TCPRoutes[1].MaxAge.D() != 2*time.Hour || c.TCPRoutes[0].SingleRole != "primary" || !c.TCPRoutes[0].CloseOnRoleLoss {
		t.Fatalf("tcpRoutes: %v", err)
	}
	for _, bad := range []string{row + row, "  - {}",
		strings.Replace(row, "singleRole: primary, ", "", 1),
		strings.Replace(row, "primary", "Bad", 1), strings.Replace(row, "sql", "1.2", 1),
		strings.Replace(row, "2h", "25h", 1), strings.Replace(row, "2h", "500ms", 1),
		strings.Replace(row, "10,", "1025,", 1)} {
		if _, err := Parse([]byte(base + bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	for _, addr := range []string{"localhost:15432", ":5000", "[::]:15432", "0.0.0.0:8080", "127.0.0.1:0", "127.0.0.1:443", "127.0.0.1:20000", "[::1]:31999", "10.0.0.1:15432", "[::1%lo]:15432"} {
		if _, err := Parse([]byte(base + strings.Replace(row, "127.0.0.1:15432", addr, 1))); err == nil {
			t.Errorf("accepted %s", addr)
		}
	}
}

func tcpView() ([]*spec.Node, []*spec.Instance) {
	nodes := []*spec.Node{
		{Meta: spec.Meta{Name: "a"}, Status: spec.NodeStatus{Ready: true, IP: "10.0.0.1"}},
		{Meta: spec.Meta{Name: "b"}, Status: spec.NodeStatus{Ready: true, IP: "fd00::2"}},
	}
	var ins []*spec.Instance
	for i, n := range nodes {
		ins = append(ins, &spec.Instance{
			Meta:   spec.Meta{Name: "pg-" + n.Name, Owner: "Service/pg", UID: 1}, // both in one batch
			Spec:   spec.InstanceSpec{Node: n.Name, Desired: spec.DesiredRun, Ports: map[string]int{"sql": 20001 + i}},
			Status: spec.InstanceStatus{Ready: true, Phase: spec.PhaseRunning},
		})
	}
	ins[0].Status.Roles = []string{"primary"}
	return nodes, ins
}

func TestTCPWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nodes, ins := tcpView()
		all := &tcpProxy{route: TCPRoute{Service: "pg", Port: "sql"}}
		primary := &tcpProxy{route: TCPRoute{Service: "pg", Port: "sql", SingleRole: "primary"}}
		ps := tcpProxies{all, primary}
		check := func(p *tcpProxy, want string) {
			t.Helper()
			got, _, ok := p.pick()
			if ok != (want != "") || ok && got.addr.String() != want {
				t.Fatalf("pick: %v %v want %q", got, ok, want)
			}
		}
		check(all, "")
		ps.update(nodes, ins, time.Time{})
		check(primary, "")
		ps.update(nodes, ins, time.Now())
		const a, b = "10.0.0.1:20001", "[fd00::2]:20002"
		check(all, a)
		check(primary, a)
		ps.update(nodes, []*spec.Instance{ins[1], ins[0]}, time.Now())
		check(all, b)
		check(primary, a)
		ins[1].Status.Roles = []string{"primary"}
		ps.update(nodes, ins, time.Now())
		check(primary, "")
		nodes[0].Status.Ready = false
		ps.update(nodes, ins, time.Now())
		check(primary, "")
		check(all, b)
		ins[0].Status.Roles = nil
		ps.update(nodes, ins, time.Now())
		check(primary, b)
		time.Sleep(15 * time.Second)
		check(primary, "")
		check(all, "")
		for _, change := range []func(*spec.Node, *spec.Instance){
			func(n *spec.Node, in *spec.Instance) { n.Status.IP = "127.0.0.1" },
			func(n *spec.Node, in *spec.Instance) { n.Status.IP = "::ffff:127.0.0.1" },
			func(n *spec.Node, in *spec.Instance) { n.Status.IP = "example.com" },
			func(n *spec.Node, in *spec.Instance) { in.Spec.PreviewUID = 10 },
			func(n *spec.Node, in *spec.Instance) { in.Spec.Desired = spec.DesiredStop },
			func(n *spec.Node, in *spec.Instance) { in.Status.Ready = false },
			func(n *spec.Node, in *spec.Instance) { in.Status.Phase = spec.PhaseLost },
			func(n *spec.Node, in *spec.Instance) { in.Owner = "Job/pg" },
			func(n *spec.Node, in *spec.Instance) { in.Spec.Ports = nil },
		} {
			nodes, ins := tcpView()
			change(nodes[0], ins[0])
			ps.update(nodes, ins[:1], time.Now())
			check(all, "")
			check(primary, "")
		}
	})
}

// Two pipes per connection let tests signal EOF in one direction only.
type halfPipe struct {
	net.Conn
	writer net.Conn
}

func (c halfPipe) Write(b []byte) (int, error) { return c.writer.Write(b) }
func (c halfPipe) CloseWrite() error           { return c.writer.Close() }
func (c halfPipe) Close() error                { c.CloseWrite(); return c.Conn.Close() }
func halfPair() (halfPipe, halfPipe) {
	a, b := net.Pipe()
	x, y := net.Pipe()
	return halfPipe{a, x}, halfPipe{y, b}
}

func TestTCPSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ln := newPipes()
		peers := make(chan halfPipe, 1)
		p := &tcpProxy{route: TCPRoute{Service: "pg", Port: "sql", MaxConnections: 1, MaxAge: spec.Duration(time.Minute)}, dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if network != "tcp" || address != "10.0.0.1:20001" {
				t.Errorf("dial %s %s", network, address)
			}
			a, b := halfPair()
			peers <- b
			return a, nil
		}}
		ps := tcpProxies{p}
		nodes, ins := tcpView()
		done := make(chan error, 1)
		go func() { done <- p.serve(ctx, ln) }()
		connect := func() halfPipe { a, b := halfPair(); ln.Conns <- b; return a }
		closed := func(c halfPipe) {
			t.Helper()
			if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
				t.Fatalf("not closed: %v", err)
			}
			c.Close()
		}
		closed(connect())
		open := func() (halfPipe, halfPipe) {
			synctest.Wait()
			ps.update(nodes, ins[:1], time.Now())
			return connect(), <-peers
		}
		client, server := open()
		closed(connect())               // at capacity
		ps.update(nil, nil, time.Now()) // a draining connection can finish
		transfer := func(src, dst halfPipe, msg string) {
			go func() { io.WriteString(src, msg); src.CloseWrite() }()
			got, err := io.ReadAll(dst)
			if err != nil || string(got) != msg {
				t.Fatalf("got %q: %v", got, err)
			}
		}
		transfer(client, server, "request\x00\xff")
		transfer(server, client, "reply")
		client.Close()
		server.Close()
		client, server = open()
		time.Sleep(time.Minute)
		closed(client)
		closed(server)
		client, server = open()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		closed(client)
		closed(server)
	})
}

func TestTCPUpgradeTraffic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var traffic upgradeTraffic
		ln := newPipes()
		backend, server := net.Pipe()
		dial := make(chan struct{})
		p := &tcpProxy{route: TCPRoute{Service: "pg", Port: "sql"}, traffic: &traffic, dial: func(context.Context, string, string) (net.Conn, error) {
			<-dial
			return backend, nil
		}}
		nodes, ins := tcpView()
		tcpProxies{p}.update(nodes, ins, time.Now())
		go p.serve(ctx, ln)
		connect := func() net.Conn {
			client, front := net.Pipe()
			ln.Conns <- front
			synctest.Wait()
			return client
		}
		client := connect()
		if traffic.idle(false) || traffic.idle(true) {
			t.Fatal("idle during dial")
		}
		close(dial)
		synctest.Wait()
		if traffic.idle(true) {
			t.Fatal("idle during session")
		}
		client.Close()
		synctest.Wait()
		server.Close()
		if !traffic.idle(true) {
			t.Fatal("not idle after session")
		}
		late := connect()
		defer late.Close()
		if _, err := late.Read(make([]byte, 1)); err != io.EOF {
			t.Fatal("late connection not refused", err)
		}
	})
}

func TestTCPRoleLoss(t *testing.T) {
	for _, tc := range []string{"expiry", "switch", "conflict", "restart", "unconfirmed", "return", "default"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				nodes, ins := tcpView()
				ln := newPipes()
				peers := make(chan net.Conn, 1)
				p := &tcpProxy{route: TCPRoute{Service: "pg", Port: "sql", SingleRole: "primary", CloseOnRoleLoss: tc != "default"}}
				p.dial = func(context.Context, string, string) (net.Conn, error) {
					a, b := net.Pipe()
					peers <- b
					return a, nil
				}
				ps := tcpProxies{p}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go p.serve(ctx, ln)
				ps.update(nodes, ins, time.Now())
				var ends []net.Conn
				for range 2 {
					client, front := net.Pipe()
					ln.Conns <- front
					ends = append(ends, client, <-peers)
				}
				synctest.Wait()
				time.Sleep(10 * time.Second)
				ps.update(nodes, ins, time.Now())
				time.Sleep(6 * time.Second)
				checkOpen := func() {
					go ends[0].Write([]byte("x"))
					var b [1]byte
					if _, err := io.ReadFull(ends[1], b[:]); err != nil || b[0] != 'x' {
						t.Fatal("session dropped", err)
					}
				}
				checkOpen()
				confirmed := time.Now()
				switch tc {
				case "switch", "default":
					ins[0].Status.Roles = nil
					ins[1].Status.Roles = []string{"primary"}
				case "conflict":
					ins[1].Status.Roles = []string{"primary"}
				case "unconfirmed":
					confirmed = time.Time{}
				case "restart":
					ins[0].Status.Restarts++
				case "return":
					ps.update(nil, nil, time.Now())
				case "expiry":
					time.Sleep(9 * time.Second)
				}
				if tc != "expiry" {
					ps.update(nodes, ins, confirmed)
				}
				if tc == "default" {
					time.Sleep(20 * time.Second)
					checkOpen()
					cancel()
				}
				synctest.Wait()
				start := time.Now()
				for _, end := range ends {
					if _, err := end.Read(make([]byte, 1)); err != io.EOF || time.Now() != start {
						t.Fatalf("session still open: %v after %s", err, time.Since(start))
					}
					end.Close()
				}
			})
		})
	}
}

func TestTCPRoleRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		nodes, ins := tcpView()
		p := &tcpProxy{route: TCPRoute{Service: "pg", Port: "sql", SingleRole: "primary", CloseOnRoleLoss: true}}
		ps := tcpProxies{p}
		ps.update(nodes, ins, time.Now())
		target, old, ok := p.pick()
		if !ok || old == nil {
			t.Fatal("no initial role")
		}
		// Model a delayed timer callback: even the same endpoint must
		// start over if the previous confirmation has already expired.
		p.expiry.Stop()
		time.Sleep(15 * time.Second)
		ps.update(nodes, ins, time.Now())
		_, fresh, ok := p.pick()
		p.expire()
		if !ok || old.Err() == nil || p.current(target, old) || fresh == nil || fresh.Err() != nil || !p.current(target, fresh) {
			t.Fatal("lost track of the role across a gap")
		}
		time.Sleep(15 * time.Second)
		synctest.Wait()
		if fresh.Err() == nil {
			t.Fatal("new role never expired")
		}
	})
}

func TestTCPDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []string{"removed", "replaced", "another instance", "timeout", "stale", "role returned", "role lost"} {
			nodes, ins := tcpView()
			p := &tcpProxy{route: TCPRoute{Service: "pg", Port: "sql"}}
			if strings.HasPrefix(tc, "role ") {
				p.route.SingleRole, p.route.CloseOnRoleLoss = "primary", true
			}
			ps := tcpProxies{p}
			ps.update(nodes, ins, time.Now().Add(-14*time.Second))
			client, front := net.Pipe()
			backend, server := net.Pipe()
			calls := 0
			p.dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
				calls++
				switch tc {
				case "role returned":
					ps.update(nil, nil, time.Now())
					ps.update(nodes, ins, time.Now())
				case "role lost":
					start := time.Now()
					ps.update(nil, nil, time.Now())
					<-ctx.Done()
					if time.Now() != start {
						t.Error("dial not interrupted")
					}
					backend.Close()
					return nil, ctx.Err()
				case "removed":
					ps.update(nil, nil, time.Now())
				case "replaced":
					ins[0].UID = 99
					ps.update(nodes, ins, time.Now())
				case "another instance":
					ins[0].Name = "pg-other"
					ps.update(nodes, ins, time.Now())
				case "stale":
					time.Sleep(time.Second)
				case "timeout":
					start := time.Now()
					<-ctx.Done()
					if time.Since(start) != 3*time.Second {
						t.Errorf("dial took %s", time.Since(start))
					}
					backend.Close()
					return nil, ctx.Err()
				}
				return backend, nil
			}
			go func() { client.Write([]byte("payload")); client.Close() }()
			p.forward(t.Context(), front)
			front.Close()
			if n, err := server.Read(make([]byte, 1)); n != 0 || err != io.EOF || calls != 1 {
				t.Fatalf("%s: forwarded %d bytes, %v after %d calls", tc, n, err, calls)
			}
			server.Close()
		}
	})
}
