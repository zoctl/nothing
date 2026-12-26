// Package dns answers the cluster's zone (nothing. by default) from the
// objects every agent watches:
//
//	web.nothing                 A or AAAA of each node with a ready instance of service web
//	_http._tcp.web.nothing      SRV of those instances' http ports
//	web-7f3a1.web.nothing       A of one instance's node (pg-0.pg.nothing for stable ones)
//	node1.node.nothing          A of node node1
//
// Names outside the zone are refused: the host's resolver sends only the
// zone here (systemd-resolved's Domains=~nothing, /etc/resolver/nothing
// on macOS), so there's nothing to forward.
package dns

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const (
	typeA    = 1
	typeNS   = 2
	typeSOA  = 6
	typeAAAA = 28
	typeSRV  = 33
	typeOPT  = 41
	typeANY  = 255

	rcodeOK       = 0
	rcodeFormErr  = 1
	rcodeServFail = 2
	rcodeNXDomain = 3
	rcodeNotImp   = 4
	rcodeRefused  = 5
)

type srv struct {
	target string
	port   uint16
}

type table struct {
	addrs  map[string][]netip.Addr
	srvs   map[string][]srv
	names  map[string]bool // every name that exists, for NXDOMAIN against NODATA
	single map[string]bool // one ready claimant, on a ready node
	until  time.Time       // leader watch deadline, published with the records
}

// Zone holds the records and answers queries.
type Zone struct {
	requireFresh bool
	domain       string // "nothing."
	ttl          uint32
	single       map[string]bool // role names requiring a recent, unambiguous answer
	data         atomic.Pointer[table]
	serial       atomic.Uint32

	// What the records were last made from, to make them again only
	// when it changed: most of what changes in a cluster (a restart
	// count, a probe's message) shows in no record.
	mu       sync.Mutex
	hadNodes []nodeIn
	hadInsts []instIn
}

// nodeIn and instIn are what the records take from a node and from an
// instance, copied: what Update was given isn't kept.
type nodeIn struct {
	name, ip string
	ready    bool
}

func (z *Zone) nodeInput(n *spec.Node) nodeIn {
	return nodeIn{n.Name, n.Status.IP, z.NeedsLeader() && n.Status.Ready}
}

type instIn struct {
	name, owner, node string
	wanted, ready     bool
	ports             []portIn
	roles             []string
}

type portIn struct {
	name string
	port int
}

func (a *instIn) same(in *spec.Instance, wanted bool) bool {
	if a.name != in.Name || a.owner != in.Owner || a.node != in.Spec.Node || a.wanted != wanted || a.ready != in.Status.Ready ||
		len(a.ports) != len(in.Spec.Ports) || !slices.Equal(a.roles, in.Status.Roles) {
		return false
	}
	// As many ports, and each one kept is there: looked up, which costs
	// less than going through a map.
	for _, p := range a.ports {
		if got, ok := in.Spec.Ports[p.name]; !ok || got != p.port {
			return false
		}
	}
	return true
}

// unchanged is whether the records made last time are these too.
func (z *Zone) unchanged(nodes []*spec.Node, instances []*spec.Instance) bool {
	if z.hadNodes == nil || len(nodes) != len(z.hadNodes) || len(instances) != len(z.hadInsts) {
		return false
	}
	for i, n := range nodes {
		if z.hadNodes[i] != z.nodeInput(n) {
			return false
		}
	}
	for i, in := range instances {
		if !z.hadInsts[i].same(in, in.Spec.Desired == spec.DesiredRun && in.Status.Phase == spec.PhaseRunning) {
			return false
		}
	}
	return true
}

func (z *Zone) keep(nodes []*spec.Node, instances []*spec.Instance) {
	z.hadNodes = make([]nodeIn, len(nodes))
	for i, n := range nodes {
		z.hadNodes[i] = z.nodeInput(n)
	}
	had := z.hadInsts
	z.hadInsts = make([]instIn, len(instances))
	for i, in := range instances {
		if i < len(had) && had[i].same(in, in.Spec.Desired == spec.DesiredRun && in.Status.Phase == spec.PhaseRunning) {
			z.hadInsts[i] = had[i]
			continue
		}
		var ports []portIn
		if len(in.Spec.Ports) > 0 {
			ports = make([]portIn, 0, len(in.Spec.Ports))
			for name, port := range in.Spec.Ports {
				ports = append(ports, portIn{name, port})
			}
		}
		z.hadInsts[i] = instIn{name: in.Name, owner: in.Owner, node: in.Spec.Node, ready: in.Status.Ready,
			wanted: in.Spec.Desired == spec.DesiredRun && in.Status.Phase == spec.PhaseRunning,
			ports:  ports, roles: slices.Clone(in.Status.Roles)}
	}
}

// New makes a zone for domain ("nothing" when empty) with a TTL in
// seconds (5 when 0). Single roles are zone-relative ROLE.SERVICE names.
func New(domain string, ttl uint32, singleRoles ...string) *Zone {
	if domain == "" {
		domain = "nothing"
	}
	if ttl == 0 {
		ttl = 5
	}
	z := &Zone{domain: strings.ToLower(strings.TrimSuffix(domain, ".")) + ".", ttl: ttl}
	if len(singleRoles) > 0 {
		z.single = make(map[string]bool, len(singleRoles))
		for _, name := range singleRoles {
			z.single[name+"."+z.domain] = true
		}
	}
	z.data.Store(&table{addrs: map[string][]netip.Addr{}, srvs: map[string][]srv{}, names: map[string]bool{}})
	return z
}

// NewFresh requires a recent leader view even for negative answers.
func NewFresh(domain string, singleRoles ...string) *Zone {
	z := New(domain, 0, singleRoles...)
	z.requireFresh = true
	return z
}

// Domain is the zone with its trailing dot.
func (z *Zone) Domain() string { return z.domain }

// Update rebuilds the records from the nodes and instances.
func (z *Zone) Update(nodes []*spec.Node, instances []*spec.Instance) {
	z.UpdateFrom(nodes, instances, time.Time{})
}

// UpdateFrom takes the start time of the full leader watch. Cached and
// follower views have no confirmation, even when the records match.
func (z *Zone) UpdateFrom(nodes []*spec.Node, instances []*spec.Instance, confirmed time.Time) {
	var until time.Time
	if z.NeedsLeader() && !confirmed.IsZero() {
		until = confirmed.Add(15 * time.Second)
	}
	z.mu.Lock()
	defer z.mu.Unlock()
	if z.unchanged(nodes, instances) {
		if z.NeedsLeader() {
			next := *z.data.Load()
			next.until = until
			z.data.Store(&next)
		}
		return
	}
	z.keep(nodes, instances)
	// About a name for each node and instance, and a few for each service.
	size := len(nodes) + 2*len(instances)
	t := &table{addrs: make(map[string][]netip.Addr, size), srvs: make(map[string][]srv, size), names: make(map[string]bool, 2*size)}
	t.names[z.domain] = true
	ips := make(map[string]netip.Addr, len(nodes))
	add := func(name string, a netip.Addr) {
		for _, have := range t.addrs[name] {
			if have == a {
				return
			}
		}
		if _, known := t.addrs[name]; !known {
			t.mark(name, z.domain)
		}
		t.addrs[name] = append(t.addrs[name], a)
	}
	for _, n := range nodes {
		a, err := netip.ParseAddr(n.Status.IP)
		if err != nil {
			continue
		}
		ips[n.Name] = a.Unmap()
		add(n.Name+".node."+z.domain, a.Unmap())
	}
	t.until = until
	if len(z.single) != 0 {
		t.single = z.singleHolders(nodes, instances, ips)
	}
	for _, in := range instances {
		svc, ok := strings.CutPrefix(in.Owner, spec.KindService+"/")
		if !ok || in.Spec.Desired != spec.DesiredRun || in.Status.Phase != spec.PhaseRunning {
			continue
		}
		a, ok := ips[in.Spec.Node]
		if !ok {
			continue
		}
		base := svc + "." + z.domain
		host := in.Name + "." + base
		add(host, a)
		if !in.Status.Ready {
			continue
		}
		serves := func(b string) {
			add(b, a)
			for port, p := range in.Spec.Ports {
				name := "_" + port + "._tcp." + b
				if _, known := t.srvs[name]; !known {
					t.mark(name, z.domain)
				}
				t.srvs[name] = append(t.srvs[name], srv{target: host, port: uint16(p)})
			}
		}
		serves(base)
		for _, role := range in.Status.Roles {
			serves(role + "." + base)
		}
	}
	for _, v := range t.addrs {
		if len(v) > 1 {
			slices.SortFunc(v, netip.Addr.Compare)
		}
	}
	for _, v := range t.srvs {
		if len(v) > 1 {
			slices.SortFunc(v, func(a, b srv) int {
				return cmp.Or(strings.Compare(a.target, b.target), cmp.Compare(a.port, b.port))
			})
		}
	}
	z.serial.Add(1)
	z.data.Store(t)
}

// mark records name and the names between it and the zone, which exist
// too (empty non-terminals answer NODATA, not NXDOMAIN).
func (t *table) mark(name, zone string) {
	for name != zone && strings.HasSuffix(name, "."+zone) {
		t.names[name] = true
		_, name, _ = strings.Cut(name, ".")
	}
}

type question struct {
	name  string // lower case, with the trailing dot
	qtype uint16
	class uint16
	raw   []byte // as asked, for the answer
}

// Handle answers one query message; maxSize is the transport's limit
// (512 for UDP without EDNS). It returns nil for a message not worth an
// answer.
func (z *Zone) Handle(msg []byte, udp bool) []byte {
	if len(msg) < 12 {
		return nil
	}
	id := binary.BigEndian.Uint16(msg[0:2])
	flags := binary.BigEndian.Uint16(msg[2:4])
	if flags&0x8000 != 0 {
		return nil // a response
	}
	rd := flags & 0x0100
	qd := binary.BigEndian.Uint16(msg[4:6])
	opcode := (flags >> 11) & 0xF
	reply := func(rcode uint16, q *question) []byte {
		out := make([]byte, 12, 512)
		binary.BigEndian.PutUint16(out[0:2], id)
		binary.BigEndian.PutUint16(out[2:4], 0x8000|opcode<<11|rd|rcode)
		if q != nil {
			binary.BigEndian.PutUint16(out[4:6], 1)
			out = append(out, q.raw...)
		}
		return out
	}
	if opcode != 0 {
		return reply(rcodeNotImp, nil)
	}
	if qd != 1 {
		return reply(rcodeFormErr, nil)
	}
	q, off, err := readQuestion(msg, 12)
	if err != nil {
		return reply(rcodeFormErr, nil)
	}
	limit := 65535
	if udp {
		limit = 512
		if size, ok := ednsSize(msg, off); ok && size > 512 {
			limit = min(int(size), 4096)
		}
	}
	if q.class != 1 && q.class != 255 {
		return reply(rcodeRefused, &q)
	}
	if q.name != z.domain && !strings.HasSuffix(q.name, "."+z.domain) {
		return reply(rcodeRefused, &q)
	}
	t := z.data.Load()
	ttl := z.ttl
	name := z.singleName(q.name)
	if z.requireFresh || name != "" {
		if (name != "" && !t.single[name]) || !time.Now().Before(t.until) {
			return reply(rcodeServFail, &q)
		}
		ttl = 0
	}
	out := reply(rcodeOK, &q)
	out[2] |= 0x04 // authoritative
	// Answers go straight into the message; one that doesn't fit comes
	// off again and the message says it was cut short.
	n, full := 0, false
	answer := func(tp uint16, rdata []byte) {
		if full {
			return
		}
		before := len(out)
		if out = rr(out, nil, tp, ttl, rdata); len(out) > limit {
			out, full = out[:before], true
			out[2] |= 0x02 // truncated
			return
		}
		n++
	}
	want := func(tp uint16) bool { return q.qtype == tp || q.qtype == typeANY }
	if want(typeA) || want(typeAAAA) {
		for _, a := range t.addrs[q.name] {
			if a.Is4() && want(typeA) {
				b := a.As4()
				answer(typeA, b[:])
			}
			if a.Is6() && want(typeAAAA) {
				b := a.As16()
				answer(typeAAAA, b[:])
			}
		}
	}
	if want(typeSRV) {
		var buf [80]byte
		for _, s := range t.srvs[q.name] {
			rdata := append(buf[:0], 0, 0, 0, 10, byte(s.port>>8), byte(s.port)) // priority, weight, port
			answer(typeSRV, appendName(rdata, s.target))
		}
	}
	if q.name == z.domain && want(typeSOA) {
		answer(typeSOA, z.soaData(ttl))
	}
	if n == 0 && !full {
		if q.name != z.domain && !t.names[q.name] {
			out[3] |= rcodeNXDomain
		}
		binary.BigEndian.PutUint16(out[8:10], 1)
		return rr(out, encodeName(z.domain), typeSOA, ttl, z.soaData(ttl))
	}
	binary.BigEndian.PutUint16(out[6:8], uint16(n))
	return out
}

// rr adds a record to b; a nil name points at the question's name.
func rr(b, name []byte, tp uint16, ttl uint32, rdata []byte) []byte {
	if name == nil {
		b = append(b, 0xC0, 12)
	} else {
		b = append(b, name...)
	}
	b = binary.BigEndian.AppendUint16(b, tp)
	b = binary.BigEndian.AppendUint16(b, 1)
	b = binary.BigEndian.AppendUint32(b, ttl)
	b = binary.BigEndian.AppendUint16(b, uint16(len(rdata)))
	return append(b, rdata...)
}

func (z *Zone) soaData(ttl uint32) []byte {
	rdata := appendName(make([]byte, 0, 96), "ns."+z.domain)
	rdata = appendName(rdata, "hostmaster."+z.domain)
	rdata = binary.BigEndian.AppendUint32(rdata, z.serial.Load())
	for _, v := range [...]uint32{60, 10, 3600, ttl} { // refresh, retry, expire, negative TTL
		rdata = binary.BigEndian.AppendUint32(rdata, v)
	}
	return rdata
}

func encodeName(name string) []byte { return appendName(nil, name) }

// appendName adds name to b in wire form.
func appendName(b []byte, name string) []byte {
	for name = strings.TrimSuffix(name, "."); name != ""; {
		l, rest, _ := strings.Cut(name, ".")
		if name = rest; l == "" {
			continue
		}
		b = append(b, byte(len(l)))
		b = append(b, l...)
	}
	return append(b, 0)
}

var errMsg = errors.New("bad message")

// readName reads a name at off (following compression pointers) and
// returns it in lower case with a trailing dot, and the offset after it.
func readName(msg []byte, off int) (string, int, error) {
	var parts []string
	end, octets := -1, 1
	for jumps := 0; ; {
		if off >= len(msg) {
			return "", 0, errMsg
		}
		l := int(msg[off])
		switch {
		case l == 0:
			if end < 0 {
				end = off + 1
			}
			return strings.ToLower(strings.Join(parts, ".")) + ".", end, nil
		case l&0xC0 == 0xC0:
			if off+1 >= len(msg) || jumps > 10 {
				return "", 0, errMsg
			}
			if end < 0 {
				end = off + 2
			}
			off = int(binary.BigEndian.Uint16(msg[off:]) & 0x3FFF)
			jumps++
		case l > 63:
			return "", 0, errMsg
		default:
			if off+1+l > len(msg) {
				return "", 0, errMsg
			}
			// No name is longer than 255 octets (RFC 1035, 2.3.4).
			if octets += 1 + l; octets > 255 {
				return "", 0, errMsg
			}
			label := string(msg[off+1 : off+1+l])
			// A dot inside a label isn't the one between two: escaped, as
			// in a zone file, it's a name the zone doesn't have.
			if strings.Contains(label, ".") {
				label = strings.ReplaceAll(label, ".", `\.`)
			}
			parts = append(parts, label)
			off += 1 + l
		}
	}
}

func readQuestion(msg []byte, off int) (question, int, error) {
	name, n, err := readName(msg, off)
	if err != nil || n+4 > len(msg) {
		return question{}, 0, errMsg
	}
	q := question{name: name, qtype: binary.BigEndian.Uint16(msg[n:]), class: binary.BigEndian.Uint16(msg[n+2:])}
	// The answer repeats the question uncompressed, as asked.
	q.raw = append(encodeNameCase(msg, off), msg[n:n+4]...)
	if name == "." {
		q.raw = append([]byte{0}, msg[n:n+4]...)
	}
	return q, n + 4, nil
}

// encodeNameCase copies the name at off, keeping its case (some
// resolvers check it).
func encodeNameCase(msg []byte, off int) []byte {
	var b []byte
	for jumps := 0; off < len(msg) && jumps <= 10; {
		l := int(msg[off])
		if l == 0 {
			break
		}
		if l&0xC0 == 0xC0 {
			off = int(binary.BigEndian.Uint16(msg[off:]) & 0x3FFF)
			jumps++
			continue
		}
		b = append(b, msg[off:off+1+l]...)
		off += 1 + l
	}
	return append(b, 0)
}

// ednsSize finds an OPT record in the additional section and returns the
// UDP size it advertises.
func ednsSize(msg []byte, off int) (uint16, bool) {
	an := int(binary.BigEndian.Uint16(msg[6:8]))
	ns := int(binary.BigEndian.Uint16(msg[8:10]))
	ar := int(binary.BigEndian.Uint16(msg[10:12]))
	for i := 0; i < an+ns+ar; i++ {
		_, n, err := readName(msg, off)
		if err != nil || n+10 > len(msg) {
			return 0, false
		}
		tp := binary.BigEndian.Uint16(msg[n:])
		class := binary.BigEndian.Uint16(msg[n+2:])
		rdlen := int(binary.BigEndian.Uint16(msg[n+8:]))
		if i >= an+ns && tp == typeOPT {
			return class, true
		}
		off = n + 10 + rdlen
	}
	return 0, false
}

// Serve answers on a UDP socket and a TCP listener (either may be nil)
// until ctx ends.
func (z *Zone) Serve(ctx context.Context, udp net.PacketConn, tcp net.Listener) {
	var wg sync.WaitGroup
	if udp != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, 4096)
			for {
				n, addr, err := udp.ReadFrom(buf)
				if err != nil {
					if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
						return
					}
					continue
				}
				if out := z.Handle(buf[:n], true); out != nil {
					udp.WriteTo(out, addr)
				}
			}
		}()
	}
	if tcp != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				c, err := tcp.Accept()
				if err != nil {
					if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
						return
					}
					time.Sleep(50 * time.Millisecond)
					continue
				}
				go z.ServeConn(c)
			}
		}()
	}
	<-ctx.Done()
	if udp != nil {
		udp.Close()
	}
	if tcp != nil {
		tcp.Close()
	}
	wg.Wait()
}

// ServeConn answers length-prefixed queries on a stream until it closes
// or sits idle for 10s.
func (z *Zone) ServeConn(c net.Conn) {
	defer c.Close()
	for {
		c.SetDeadline(time.Now().Add(10 * time.Second))
		var l [2]byte
		if _, err := io.ReadFull(c, l[:]); err != nil {
			return
		}
		msg := make([]byte, binary.BigEndian.Uint16(l[:]))
		if _, err := io.ReadFull(c, msg); err != nil {
			return
		}
		out := z.Handle(msg, false)
		if out == nil {
			return
		}
		if _, err := c.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(out))), out...)); err != nil {
			return
		}
	}
}
