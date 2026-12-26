package agent

import (
	"errors"
	"fmt"
	"syscall"
)

func checkSocketRange(n int) error {
	// net.FileListener and net.FilePacketConn infer the protocol from SO_TYPE.
	// systemd can also pass SCTP streams and UDP-Lite datagrams.
	v6Only := -1
	for fd := 3; fd < 3+n; fd++ {
		proto, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_PROTOCOL)
		if err != nil {
			return fmt.Errorf("systemd fd %d: %w", fd, err)
		}
		if proto != syscall.IPPROTO_TCP && proto != syscall.IPPROTO_UDP {
			return fmt.Errorf("systemd fd %d: expected TCP or UDP", fd)
		}
		addr, err := syscall.Getsockname(fd)
		if err != nil {
			return err
		}
		if a, ok := addr.(*syscall.SockaddrInet6); ok && a.Addr == [16]byte{} {
			only, err := syscall.GetsockoptInt(fd, syscall.IPPROTO_IPV6, syscall.IPV6_V6ONLY)
			if err != nil {
				return err
			}
			if v6Only >= 0 && v6Only != only {
				return errors.New("systemd wildcard sockets disagree on IPv6-only mode")
			}
			v6Only = only
		}
	}
	return nil
}
