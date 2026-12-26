package dns

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Probe asks the named endpoint directly. A system lookup could use the
// hosts file or search domains and would hide the authoritative bit.
func Probe(ctx context.Context, endpoint netip.AddrPort, name string, authoritative bool) ([]netip.Addr, error) {
	name = strings.ToLower(strings.TrimSuffix(name, "."))
	if len(name) > 253 {
		return nil, errors.New("DNS name too long")
	}
	for label := range strings.SplitSeq(name, ".") {
		if err := spec.ValidName(label, 63); err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var addrs []netip.Addr
	for _, tp := range []uint16{typeA, typeAAAA} {
		var d net.Dialer
		c, err := d.DialContext(ctx, "tcp", endpoint.String())
		if err != nil {
			return nil, err
		}
		deadline, _ := ctx.Deadline()
		c.SetDeadline(deadline)
		stop := context.AfterFunc(ctx, func() { c.Close() })
		ips, err := ask(c, name+".", tp, authoritative)
		stop()
		c.Close()
		if err != nil {
			return nil, err
		}
		addrs = append(addrs, ips...)
	}
	slices.SortFunc(addrs, netip.Addr.Compare)
	return slices.Compact(addrs), nil
}

func ask(c io.ReadWriter, name string, tp uint16, authoritative bool) ([]netip.Addr, error) {
	q := make([]byte, 12)
	rand.Read(q[:2])
	if !authoritative {
		q[2] = 1 // recursion desired
	}
	q[5] = 1
	q = appendName(q, name)
	q = binary.BigEndian.AppendUint16(q, tp)
	q = binary.BigEndian.AppendUint16(q, 1)
	if _, err := c.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(q))), q...)); err != nil {
		return nil, err
	}
	var size [2]byte
	if _, err := io.ReadFull(c, size[:]); err != nil {
		return nil, err
	}
	msg := make([]byte, binary.BigEndian.Uint16(size[:]))
	if _, err := io.ReadFull(c, msg); err != nil {
		return nil, err
	}
	return probeAnswers(msg, binary.BigEndian.Uint16(q), name, tp, authoritative)
}

func probeAnswers(msg []byte, id uint16, name string, tp uint16, authoritative bool) ([]netip.Addr, error) {
	if len(msg) < 12 || binary.BigEndian.Uint16(msg) != id || msg[2]&0xfa != 0x80 || binary.BigEndian.Uint16(msg[4:]) != 1 {
		return nil, errMsg
	}
	q, off, err := readQuestion(msg, 12)
	if err != nil || q.name != name || q.qtype != tp || q.class != 1 {
		return nil, errMsg
	}
	if code := msg[3] & 15; code != 0 {
		return nil, fmt.Errorf("DNS response code %d", code)
	}
	if authoritative && msg[2]&4 == 0 {
		return nil, errors.New("answer not authoritative")
	}
	var ips []netip.Addr
	for range binary.BigEndian.Uint16(msg[6:]) {
		owner, n, err := readName(msg, off)
		if err != nil || n+10 > len(msg) || owner != name || binary.BigEndian.Uint16(msg[n:]) != tp || binary.BigEndian.Uint16(msg[n+2:]) != 1 {
			return nil, errMsg
		}
		off = n + 10 + int(binary.BigEndian.Uint16(msg[n+8:]))
		if off > len(msg) {
			return nil, errMsg
		}
		ip, ok := netip.AddrFromSlice(msg[n+10 : off])
		if !ok || ip.Is4() != (tp == typeA) {
			return nil, errMsg
		}
		ips = append(ips, ip)
	}
	return ips, nil
}
