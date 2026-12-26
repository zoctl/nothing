package agent

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestSocketActivation(t *testing.T) {
	c := &Config{}
	t.Setenv("NOTHING_SUPERVISOR_SOCKETS", "")
	t.Setenv("LISTEN_PID", "")
	t.Setenv("LISTEN_FDS", "")
	if s, err := supervisorSockets(c, "supervisor", false); s != nil || err != nil {
		t.Fatal(s, err)
	}
	pid := strconv.Itoa(os.Getpid())
	for _, tc := range []struct{ opt, pid, n, part string }{
		{"", "", "1", "supervisor"},
		{"", "0", "1", "supervisor"},
		{"1", "", "1", "supervisor"},
		{"", pid, "1", "supervisor"},
		{"1", pid, "1", "control"},
		{"1", pid, "1", ""},
		{"1", pid, "0", "supervisor"},
		{"1", pid, "4", "supervisor"},
		{"1", pid, "x", "supervisor"},
	} {
		t.Setenv("NOTHING_SUPERVISOR_SOCKETS", tc.opt)
		t.Setenv("LISTEN_PID", tc.pid)
		t.Setenv("LISTEN_FDS", tc.n)
		if _, err := supervisorSockets(c, tc.part, true); err == nil {
			t.Fatal("accepted", tc)
		}
	}
}

func TestSocketDescriptors(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	c := &Config{DNS: &Listen{Listen: "127.0.0.1:5354"}}
	if _, err := takeSockets(c, []*os.File{r}); err == nil {
		t.Fatal("accepted pipe")
	}
	for _, kind := range []int{syscall.SOCK_STREAM, syscall.SOCK_DGRAM} {
		pair, err := syscall.Socketpair(syscall.AF_UNIX, kind, 0)
		if err != nil {
			t.Fatal(err)
		}
		f := os.NewFile(uintptr(pair[0]), "connected")
		defer f.Close()
		defer syscall.Close(pair[1])
		if _, err := takeSockets(c, []*os.File{f}); err == nil {
			t.Fatal("accepted connected socket")
		}
		if _, err := f.Stat(); err != nil {
			t.Fatal("closed original", err)
		}
	}
}

type socketPacket struct {
	net.PacketConn
	addr   *net.UDPAddr
	closed bool
}

func (p *socketPacket) LocalAddr() net.Addr { return p.addr }
func (p *socketPacket) Close() error        { p.closed = true; return nil }

type socketListener struct {
	*pipes
	addr *net.TCPAddr
}

func (l *socketListener) Addr() net.Addr { return l.addr }

func TestSocketSet(t *testing.T) {
	c := &Config{DNS: &Listen{Listen: "127.0.0.1:5354"}, Ingress: &Listen{}}
	for _, tc := range []struct{ network, addr, want string }{
		{"tcp", "[::]:8080", "ingress"},
		{"udp", "[::]:8080", ""},
		{"tcp", "127.0.0.1:8080", ""},
		{"tcp", "0.0.0.0:5354", ""},
		{"udp", "[::]:5354", ""},
		{"tcp", "127.0.0.1:0", ""},
		{"udp", "127.0.0.1:5354", "dns-udp"},
	} {
		if got := c.socketRole(tc.network, netip.MustParseAddrPort(tc.addr)); got != tc.want {
			t.Errorf("%+v: %q", tc, got)
		}
	}
	var s sockets
	ingress := &socketListener{newPipes(), &net.TCPAddr{IP: net.IPv4zero, Port: 8080}}
	dns := &socketListener{newPipes(), &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5354}}
	udp := &socketPacket{addr: &net.UDPAddr{IP: dns.addr.IP, Port: 5354}}
	for _, conn := range []io.Closer{ingress, udp, dns} {
		if s.complete(c) {
			t.Fatal("accepted partial set")
		}
		if err := s.register(c, conn); err != nil {
			t.Fatal(err)
		}
	}
	if !s.complete(c) || s.ingress != ingress || s.tcp != dns || s.udp != udp {
		t.Fatal("listeners swapped")
	}
	extra := &socketPacket{addr: udp.addr}
	if s.register(c, extra) == nil || !extra.closed || udp.closed {
		t.Fatal("duplicate UDP ownership")
	}
	dup := &socketListener{newPipes(), ingress.addr}
	if s.register(c, dup) == nil {
		t.Fatal("accepted duplicate ingress")
	}
	s.close()
	if !udp.closed {
		t.Fatal("UDP leaked")
	}
	for _, ln := range []*socketListener{ingress, dns, dup} {
		select {
		case <-ln.Done():
		default:
			t.Fatal("listener leaked")
		}
	}
}

func TestSocketTCPCounts(t *testing.T) {
	c := &Config{DNS: &Listen{Listen: "127.0.0.1:5354"}, Ingress: &Listen{}, TCPRoutes: make([]TCPRoute, 16)}
	for n := -1; n <= 20; n++ {
		if c.socketCountOK(n) != (n == 3 || n == 19) {
			t.Errorf("unexpected socket count check for %d", n)
		}
	}
	c.TCPRoutes = append(c.TCPRoutes, TCPRoute{})
	if c.socketCountOK(20) {
		t.Fatal("accepted too many routes")
	}
	c.DNS.Listen, c.Ingress, c.TCPRoutes = "off", nil, c.TCPRoutes[:2]
	if c.socketCountOK(0) || c.socketCountOK(1) || !c.socketCountOK(2) || c.socketCountOK(3) {
		t.Fatal("wrong route-only socket count")
	}
}

func TestSocketTCPRoutes(t *testing.T) {
	c := &Config{Ingress: &Listen{}, TCPRoutes: []TCPRoute{{Listen: "127.0.0.1:15432"}, {Listen: "[::1]:15432"}}}
	listener := func(addr string) *socketListener {
		return &socketListener{newPipes(), net.TCPAddrFromAddrPort(netip.MustParseAddrPort(addr))}
	}
	var s sockets
	ingress := listener("[::]:8080")
	if s.register(c, ingress) != nil || !s.complete(c) {
		t.Fatal("legacy socket unit must not need TCP routes")
	}
	v4, v6 := listener(c.TCPRoutes[0].Listen), listener(c.TCPRoutes[1].Listen)
	if s.register(c, v6) != nil || s.complete(c) {
		t.Fatal("expected incomplete route set")
	}
	udp := &socketPacket{addr: &net.UDPAddr{IP: v4.addr.IP, Port: v4.addr.Port}}
	if s.register(c, udp) == nil || !udp.closed {
		t.Fatal("accepted or leaked UDP route")
	}
	for _, addr := range []string{"[::1]:15432", "[::1%lo]:15432", "[::]:15432", "0.0.0.0:15432", "127.0.0.2:15432", "127.0.0.1:15433", "10.0.0.1:15432"} {
		extra := listener(addr)
		if s.register(c, extra) == nil {
			t.Fatal("accepted", addr)
		}
		select {
		case <-extra.Done():
		default:
			t.Fatal("leaked", addr)
		}
	}
	if s.register(c, v4) != nil || !s.complete(c) || s.routes[c.TCPRoutes[0].Listen] != v4 || s.routes[c.TCPRoutes[1].Listen] != v6 {
		t.Fatal("missing or swapped TCP listeners")
	}
	s.close()
	for _, ln := range []*socketListener{ingress, v4, v6} {
		select {
		case <-ln.Done():
		default:
			t.Fatal("leaked", ln.Addr())
		}
	}
}

func TestSocketTCPFirstWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		route := TCPRoute{Listen: "127.0.0.1:15432", Service: "pg", Port: "sql"}
		ln := newPipes()
		s := sockets{routes: map[string]net.Listener{route.Listen: ln}}
		defer s.close()
		var traffic upgradeTraffic
		backend, server := net.Pipe()
		defer server.Close()
		p := &tcpProxy{route: route, traffic: &traffic, dial: func(_ context.Context, network, addr string) (net.Conn, error) {
			if network != "tcp" || addr != "10.0.0.1:20001" {
				t.Errorf("unexpected dial %s %s", network, addr)
			}
			return backend, nil
		}}
		var servers sync.WaitGroup
		errc := make(chan error, 1)
		update := s.serveRoutes(ctx, tcpProxies{p}, &servers, errc)
		client, front := net.Pipe()
		defer client.Close()
		accepted := make(chan struct{})
		go func() {
			select {
			case ln.Conns <- front:
				close(accepted)
			case <-ln.Done():
				front.Close()
			}
		}()
		nodes, ins := tcpView()
		for _, confirmed := range []time.Time{{}, time.Now().Add(-15 * time.Second)} {
			update(nodes, ins, confirmed)
			synctest.Wait()
			select {
			case <-accepted:
				t.Fatal("accepted without fresh endpoints")
			default:
			}
		}
		update(nodes, ins, time.Now())
		synctest.Wait()
		if traffic.idle(true) {
			t.Fatal("queued connection didn't reach the proxy or block idle upgrade")
		}
		update(nil, nil, time.Now())
		synctest.Wait()
		if _, _, ok := p.pick(); ok || traffic.idle(true) {
			t.Fatal("later watch must update targets without dropping the session")
		}
		client.Close()
		synctest.Wait()
		if !traffic.idle(true) {
			t.Fatal("session still active")
		}
		cancel()
		servers.Wait()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

func TestSocketTCPStopBeforeWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	p := &tcpProxy{route: TCPRoute{Listen: "127.0.0.1:15432"}}
	ln := newPipes()
	s := sockets{routes: map[string]net.Listener{p.route.Listen: ln}}
	var servers sync.WaitGroup
	s.serveRoutes(ctx, tcpProxies{p}, &servers, make(chan error, 1))
	cancel()
	servers.Wait()
	s.close()
	select {
	case <-ln.Done():
	default:
		t.Fatal("leaked queued listener")
	}
}

func TestSocketWildcardDNS(t *testing.T) {
	c := &Config{DNS: &Listen{Listen: ":5354"}}
	var s sockets
	defer s.close()
	udp := &socketPacket{addr: &net.UDPAddr{IP: net.IPv4zero, Port: 5354}}
	tcp := &socketListener{newPipes(), &net.TCPAddr{IP: net.IPv6zero, Port: 5354}}
	if s.register(c, tcp) != nil || s.register(c, udp) != nil || s.complete(c) {
		t.Fatal("mismatched DNS address families")
	}
	tcp.addr.IP = net.IPv4zero
	if !s.complete(c) {
		t.Fatal("matching DNS sockets rejected")
	}
}

func TestSocketHandoffConfig(t *testing.T) {
	c := &Config{TLS: &TLS{CA: write(t, "ca", "test")}, Token: "fixture", RequireEmptyCgroup: true, Runtimes: []string{"exec"}, DNS: &Listen{Listen: "127.0.0.1:5354"}, Ingress: &Listen{}}
	var s sockets
	defer s.close()
	for _, conn := range []io.Closer{
		&socketListener{newPipes(), &net.TCPAddr{IP: net.IPv4zero, Port: 8080}},
		&socketListener{newPipes(), &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5354}},
		&socketPacket{addr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5354}},
	} {
		if _, err := handoffConfig(c, &s); err == nil {
			t.Fatal("accepted incomplete set")
		}
		if err := s.register(c, conn); err != nil {
			t.Fatal(err)
		}
	}
	id, err := handoffConfig(c, &s)
	if err != nil {
		t.Fatal(err)
	}
	c.Ingress.Listen = ":9090"
	if changed, err := handoffConfig(c, &s); err == nil && id == changed {
		t.Fatal("missed ingress change")
	}
	c.Ingress.Listen = ""
	c.TCPRoutes = []TCPRoute{{Listen: "127.0.0.1:15432", Service: "pg", Port: "sql"}}
	if err := s.register(c, &socketListener{newPipes(), &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 15432}}); err != nil {
		t.Fatal(err)
	}
	if _, err := handoffConfig(c, &s); err == nil {
		t.Fatal("accepted handoff with activated TCP routes")
	}
}

// Use stand-ins at systemd's descriptor numbers in a disposable process.
// Verify a failed exec restores privacy, then exec for real on the same set.
func TestSocketHandoffExec(t *testing.T) {
	if os.Getenv("NOTHING_TEST_SOCKET_EXEC") == "1" {
		var s sockets
		defer s.close()
		for fd := 3; fd <= 5; fd++ {
			s.originals = append(s.originals, os.NewFile(uintptr(fd), "fixture"))
			if err := socketFlags(fd, syscall.FD_CLOEXEC); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.pass(nil, func(env []string) error { return syscall.Exec("/nonexistent/nothing", []string{"nothing"}, env) }); err != syscall.ENOENT {
			t.Fatal(err)
		}
		for fd := 3; fd <= 5; fd++ {
			flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFD, 0)
			if errno != 0 || flags&syscall.FD_CLOEXEC == 0 {
				t.Fatalf("fd %d not private after failure", fd)
			}
		}
		t.Fatal(s.pass(nil, func(env []string) error {
			return syscall.Exec("/bin/sh", []string{"sh", "-ec", `[ "$LISTEN_PID" = "$$" ]
[ "$LISTEN_FDS" = 3 ]
[ "$NOTHING_SUPERVISOR_SOCKETS" = 1 ]
printf a >&3
printf b >&4
printf c >&5`}, env)
		}))
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSocketHandoffExec$")
	cmd.Env = append(os.Environ(), "NOTHING_TEST_SOCKET_EXEC=1")
	for range 3 {
		f, err := os.CreateTemp(t.TempDir(), "descriptor")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		cmd.ExtraFiles = append(cmd.ExtraFiles, f)
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for i, f := range cmd.ExtraFiles {
		if b, err := os.ReadFile(f.Name()); err != nil || string(b) != "abc"[i:i+1] {
			t.Fatal("lost or swapped descriptor", i+3, err)
		}
	}
}

func TestSocketFirstWatch(t *testing.T) {
	var order string
	sync := afterFirstWatch(func([]*spec.Object) { order += "update " }, func() { order += "serve " })
	if order != "" {
		t.Fatal("served before watch")
	}
	sync(nil)
	sync(nil)
	if order != "update serve update " {
		t.Fatal(order)
	}
	dnsOnly := afterFirstWatch(nil, func() { order += "dns " })
	dnsOnly(nil)
	dnsOnly(nil)
	if order != "update serve update dns " {
		t.Fatal(order)
	}
}
