package agent

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// systemd retains its copies across service restarts. Don't take requests
// off the queues until the zone and router have a full watch, even if the
// supervisor starts offline workloads before a leader is available.
func afterFirstWatch(update func([]*spec.Object), start func()) func([]*spec.Object) {
	once := sync.OnceFunc(start)
	return func(objects []*spec.Object) {
		if update != nil {
			update(objects)
		}
		once()
	}
}

type sockets struct {
	originals    []*os.File // systemd descriptors 3..N, retained only for a planned exec
	udp          net.PacketConn
	tcp, ingress net.Listener
	routes       map[string]net.Listener // canonical tcpRoutes.listen address
}

func (s *sockets) close() {
	for _, f := range s.originals {
		f.Close()
	}
	if s.udp != nil {
		s.udp.Close()
	}
	if s.tcp != nil {
		s.tcp.Close()
	}
	if s.ingress != nil {
		s.ingress.Close()
	}
	for _, ln := range s.routes {
		ln.Close()
	}
}

// Reject impossible counts before touching any descriptors. Older socket
// units leave all local TCP routes to the supervisor.
func (c *Config) socketCountOK(n int) bool {
	base := 0
	if c.DNS != nil && c.DNS.Listen != "" && c.DNS.Listen != "off" {
		base += 2
	}
	if c.Ingress != nil {
		base++
	}
	return n > 0 && len(c.TCPRoutes) <= maxTCPRoutes && (n == base || n == base+len(c.TCPRoutes))
}

func supervisorSockets(c *Config, part string, handoff bool) (*sockets, error) {
	requested := os.Getenv("NOTHING_SUPERVISOR_SOCKETS")
	pid, count := os.Getenv("LISTEN_PID"), os.Getenv("LISTEN_FDS")
	if requested == "" && pid == "" && count == "" {
		return nil, nil
	}
	if requested != "1" || pid != strconv.Itoa(os.Getpid()) || part != "supervisor" {
		return nil, errors.New("socket activation needs a Linux supervisor, NOTHING_SUPERVISOR_SOCKETS=1 and systemd sockets for this process")
	}
	n, err := strconv.Atoi(count)
	if err != nil || !c.socketCountOK(n) {
		return nil, errors.New("expected systemd sockets for DNS and ingress and either all or no TCP routes")
	}
	// Keep all listeners private before runtime probes or any other child starts.
	// net.FileListener and net.FilePacketConn serve from close-on-exec copies.
	// Check the full range before duplicating anything. A missing descriptor
	// must not be filled by a new copy of an earlier socket.
	if err := checkSocketRange(n); err != nil {
		return nil, err
	}
	var files []*os.File
	defer func() {
		for _, f := range files {
			f.Close()
		}
	}()
	for i := range n {
		files = append(files, os.NewFile(uintptr(3+i), "systemd"))
		if err := socketFlags(3+i, syscall.FD_CLOEXEC); err != nil {
			return nil, err
		}
	}
	for _, key := range []string{"LISTEN_PID", "LISTEN_PIDFDID", "LISTEN_FDS", "LISTEN_FDNAMES", "NOTHING_SUPERVISOR_SOCKETS"} {
		os.Unsetenv(key)
	}
	s, err := takeSockets(c, files)
	if err == nil && handoff {
		s.originals, files = files, nil
	}
	return s, err
}

func socketFlags(fd, flags int) error {
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_SETFD, uintptr(flags))
	if errno != 0 {
		return errno
	}
	return nil
}

// PassOutput holds ForkLock until exec or failure. Recreate systemd's
// environment only for the replacement, never for a workload. Keep the
// original descriptor numbers so startup runs the same socket checks.
func (s *sockets) pass(env []string, exec func([]string) error) error {
	if s == nil {
		return exec(env)
	}
	for i := range s.originals {
		if err := socketFlags(3+i, 0); err != nil {
			return err
		}
		defer syscall.CloseOnExec(3 + i)
	}
	return exec(append(env, "NOTHING_SUPERVISOR_SOCKETS=1", "LISTEN_PID="+strconv.Itoa(os.Getpid()), "LISTEN_FDS="+strconv.Itoa(len(s.originals))))
}

// Match the protocol and bound address rather than trusting descriptor order.
// A change to the config mustn't accidentally expose a private DNS server.
func (c *Config) socketRole(network string, addr netip.AddrPort) string {
	if !addr.IsValid() || addr.Port() == 0 {
		return ""
	}
	addr = netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port())
	matches := func(listen string) bool {
		return listen == addr.String() || (addr.Addr().IsUnspecified() && listen == ":"+strconv.Itoa(int(addr.Port())))
	}
	if c.DNS != nil && matches(c.DNS.Listen) {
		if network == "udp" {
			return "dns-udp"
		}
		if network == "tcp" {
			return "dns-tcp"
		}
	}
	if network == "tcp" && c.Ingress != nil && matches(cmp.Or(c.Ingress.Listen, ":8080")) {
		return "ingress"
	}
	if network == "tcp" && validTCPListen(addr) {
		listen := addr.String()
		for _, r := range c.TCPRoutes {
			if listen == r.Listen {
				return "tcp-route"
			}
		}
	}
	return ""
}

func takeSockets(c *Config, files []*os.File) (*sockets, error) {
	var s sockets
	for _, f := range files {
		if err := s.add(c, f); err != nil {
			s.close()
			return nil, fmt.Errorf("systemd socket: %w", err)
		}
	}
	if !s.complete(c) {
		s.close()
		return nil, errors.New("systemd must supply every configured DNS and ingress socket and either all or no TCP routes")
	}
	return &s, nil
}

func (s *sockets) complete(c *Config) bool {
	dns := c.DNS != nil && c.DNS.Listen != "" && c.DNS.Listen != "off"
	if dns != (s.udp != nil) || dns != (s.tcp != nil) || (c.Ingress != nil) != (s.ingress != nil) {
		return false
	}
	if len(s.routes) != 0 {
		if len(s.routes) != len(c.TCPRoutes) {
			return false
		}
		for _, r := range c.TCPRoutes {
			if s.routes[r.Listen] == nil {
				return false
			}
		}
	}
	// A wildcard can match either family. DNS needs both protocols on the same address.
	return !dns || s.udp.LocalAddr().String() == s.tcp.Addr().String()
}

func (s *sockets) add(c *Config, f *os.File) error {
	fd := int(f.Fd())
	kind, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_TYPE)
	if err != nil {
		return err
	}
	switch kind {
	case syscall.SOCK_DGRAM:
		if _, err := syscall.Getpeername(fd); err != syscall.ENOTCONN {
			return errors.New("expected unconnected datagram socket")
		}
		pc, err := net.FilePacketConn(f)
		if err != nil {
			return err
		}
		return s.register(c, pc)
	case syscall.SOCK_STREAM:
		listening, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_ACCEPTCONN)
		if err != nil || listening != 1 {
			return errors.New("expected listening stream socket")
		}
		ln, err := net.FileListener(f)
		if err != nil {
			return err
		}
		return s.register(c, ln)
	}
	return errors.New("expected datagram or stream socket")
}

// register takes ownership even if the descriptor doesn't fit the config.
func (s *sockets) register(c *Config, socket io.Closer) error {
	switch conn := socket.(type) {
	case net.PacketConn:
		if a, ok := conn.LocalAddr().(*net.UDPAddr); ok && c.socketRole("udp", a.AddrPort()) == "dns-udp" && s.udp == nil {
			s.udp = conn
			return nil
		}
	case net.Listener:
		if a, ok := conn.Addr().(*net.TCPAddr); ok {
			role := c.socketRole("tcp", a.AddrPort())
			switch {
			case role == "dns-tcp" && s.tcp == nil:
				s.tcp = conn
				return nil
			case role == "ingress" && s.ingress == nil:
				s.ingress = conn
				return nil
			case role == "tcp-route" && s.routes[a.String()] == nil:
				if s.routes == nil {
					s.routes = make(map[string]net.Listener)
				}
				s.routes[a.String()] = conn
				return nil
			}
		}
	}
	socket.Close()
	return errors.New("duplicate or unexpected socket for configured DNS, ingress or TCP route addresses")
}

// Register the goroutines before the agent starts, not from a watch callback
// that could race shutdown. OnSync alone doesn't confirm endpoints.
func (s *sockets) serveRoutes(ctx context.Context, ps tcpProxies, servers *sync.WaitGroup, errc chan<- error) func([]*spec.Node, []*spec.Instance, time.Time) {
	ready := make(chan struct{})
	start := sync.OnceFunc(func() { close(ready) })
	for _, p := range ps {
		ln := s.routes[p.route.Listen]
		delete(s.routes, p.route.Listen) // the goroutine owns the listener now
		servers.Go(func() {
			select {
			case <-ctx.Done():
			case <-ready:
			}
			if ctx.Err() != nil {
				ln.Close()
				return
			}
			errc <- p.serve(ctx, ln)
		})
	}
	return func(nodes []*spec.Node, instances []*spec.Instance, confirmed time.Time) {
		ps.update(nodes, instances, confirmed)
		if time.Now().Before(confirmed.Add(tcpWatchTTL)) {
			start()
		}
	}
}
