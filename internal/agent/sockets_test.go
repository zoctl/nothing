package agent

import (
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"syscall"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

func TestSocketActivation(t *testing.T) {
	c := &Config{}
	t.Setenv("NOTHING_SUPERVISOR_SOCKETS", "")
	t.Setenv("LISTEN_PID", "")
	t.Setenv("LISTEN_FDS", "")
	if s, err := supervisorSockets(c, "supervisor"); s != nil || err != nil {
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
		if _, err := supervisorSockets(c, tc.part); err == nil {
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
		case <-ln.done:
		default:
			t.Fatal("listener leaked")
		}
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
