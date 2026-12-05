package dns

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func zone() *Zone {
	z := New("", 0)
	node := func(name, ip string) *spec.Node {
		return &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: name}, Status: spec.NodeStatus{IP: ip, Ready: true}}
	}
	inst := func(name, owner, node string, ready bool, ports map[string]int) *spec.Instance {
		return &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: name, Owner: owner},
			Spec:   spec.InstanceSpec{Node: node, Desired: spec.DesiredRun, Ports: ports},
			Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: ready}}
	}
	z.Update(
		[]*spec.Node{node("n1", "10.0.0.1"), node("n2", "10.0.0.2"), node("n6", "fd00::6")},
		[]*spec.Instance{
			inst("web-a", "Service/web", "n1", true, map[string]int{"http": 20000}),
			inst("web-b", "Service/web", "n2", true, map[string]int{"http": 20001}),
			inst("web-c", "Service/web", "n6", false, map[string]int{"http": 20002}),
			inst("pg-0", "Service/pg", "n2", true, map[string]int{"pg": 5432}),
			withRoles(inst("pg-1", "Service/pg", "n1", true, map[string]int{"pg": 5432}), "primary"),
			withRoles(inst("pg-2", "Service/pg", "n6", false, map[string]int{"pg": 5432}), "primary"),
			inst("job-x", "Job/x", "n1", true, nil),
		})
	return z
}

// withRoles gives in roles its probes passed.
func withRoles(in *spec.Instance, roles ...string) *spec.Instance {
	in.Status.Roles = roles
	return in
}

func query(name string, tp uint16, edns bool) []byte {
	b := []byte{0x12, 0x34, 0x01, 0x00, 0, 1, 0, 0, 0, 0, 0, 0}
	b = append(b, encodeName(name)...)
	b = binary.BigEndian.AppendUint16(b, tp)
	b = binary.BigEndian.AppendUint16(b, 1)
	if edns {
		b[11] = 1
		b = append(b, 0, 0, typeOPT, 0x10, 0, 0, 0, 0, 0, 0, 0) // size 4096
	}
	return b
}

type answer struct {
	rcode   int
	aa, tc  bool
	answers []string
	ns      int
}

func parse(t *testing.T, msg []byte) answer {
	t.Helper()
	if binary.BigEndian.Uint16(msg[0:2]) != 0x1234 {
		t.Fatal("id")
	}
	a := answer{rcode: int(msg[3] & 0xF), aa: msg[2]&0x04 != 0, tc: msg[2]&0x02 != 0, ns: int(binary.BigEndian.Uint16(msg[8:10]))}
	_, off, err := readName(msg, 12)
	if err != nil {
		t.Fatal(err)
	}
	off += 4
	for range binary.BigEndian.Uint16(msg[6:8]) {
		_, n, err := readName(msg, off)
		if err != nil {
			t.Fatal(err)
		}
		tp := binary.BigEndian.Uint16(msg[n:])
		rd := msg[n+10 : n+10+int(binary.BigEndian.Uint16(msg[n+8:]))]
		switch tp {
		case typeA, typeAAAA:
			ip, _ := net.IP(rd).MarshalText()
			a.answers = append(a.answers, string(ip))
		case typeSRV:
			target, _, _ := readName(msg, n+10+6)
			a.answers = append(a.answers, target+":"+itoa(int(binary.BigEndian.Uint16(rd[4:6]))))
		default:
			a.answers = append(a.answers, "type"+itoa(int(tp)))
		}
		off = n + 10 + len(rd)
	}
	sort.Strings(a.answers)
	return a
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	s := ""
	for ; n > 0; n /= 10 {
		s = string(rune('0'+n%10)) + s
	}
	return s
}

func TestAnswers(t *testing.T) {
	z := zone()
	cases := []struct {
		name  string
		tp    uint16
		rcode int
		want  string
	}{
		{"web.nothing.", typeA, 0, "10.0.0.1,10.0.0.2"},
		{"WEB.Nothing", typeA, 0, "10.0.0.1,10.0.0.2"},
		{"web.nothing.", typeAAAA, 0, ""}, // web-c isn't ready
		{"web-c.web.nothing.", typeAAAA, 0, "fd00::6"},
		{"_http._tcp.web.nothing.", typeSRV, 0, "web-a.web.nothing.:20000,web-b.web.nothing.:20001"},
		{"pg-0.pg.nothing.", typeA, 0, "10.0.0.2"},
		{"pg.nothing.", typeA, 0, "10.0.0.1,10.0.0.2"},
		{"primary.pg.nothing.", typeA, 0, "10.0.0.1"}, // pg-2 isn't ready
		{"_pg._tcp.primary.pg.nothing.", typeSRV, 0, "pg-1.pg.nothing.:5432"},
		{"replica.pg.nothing.", typeA, rcodeNXDomain, ""},
		{"n1.node.nothing.", typeA, 0, "10.0.0.1"},
		{"node.nothing.", typeA, 0, ""}, // exists, no records
		{"_tcp.web.nothing.", typeSRV, 0, ""},
		{"x.nothing.", typeA, rcodeNXDomain, ""}, // jobs aren't in DNS
		{"nothing.", typeSOA, 0, "type6"},
		{"example.com.", typeA, rcodeRefused, ""},
	}
	for _, c := range cases {
		a := parse(t, z.Handle(query(c.name, c.tp, false), true))
		if a.rcode != c.rcode || strings.Join(a.answers, ",") != c.want {
			t.Errorf("%s type %d: rcode %d %v, want %d %q", c.name, c.tp, a.rcode, a.answers, c.rcode, c.want)
		}
		if c.rcode != rcodeRefused && !a.aa {
			t.Errorf("%s: not authoritative", c.name)
		}
		if c.want == "" && c.rcode != rcodeRefused && a.ns != 1 {
			t.Errorf("%s: no SOA for the negative answer", c.name)
		}
	}
}

func TestTruncation(t *testing.T) {
	z := New("nothing", 0)
	var nodes []*spec.Node
	var ins []*spec.Instance
	for i := range 60 {
		name := "n" + itoa(i)
		nodes = append(nodes, &spec.Node{Meta: spec.Meta{Name: name}, Status: spec.NodeStatus{IP: "10.0.1." + itoa(i+1)}})
		ins = append(ins, &spec.Instance{Meta: spec.Meta{Name: "big-" + itoa(i), Owner: "Service/big"},
			Spec: spec.InstanceSpec{Node: name, Desired: spec.DesiredRun}, Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}})
	}
	z.Update(nodes, ins)
	udp := z.Handle(query("big.nothing.", typeA, false), true)
	if a := parse(t, udp); !a.tc || len(udp) > 512 {
		t.Fatalf("udp: tc %v, %d bytes", a.tc, len(udp))
	}
	if a := parse(t, z.Handle(query("big.nothing.", typeA, true), true)); a.tc || len(a.answers) != 60 {
		t.Fatalf("edns: tc %v, %d answers", a.tc, len(a.answers))
	}
	if a := parse(t, z.Handle(query("big.nothing.", typeA, false), false)); a.tc || len(a.answers) != 60 {
		t.Fatalf("tcp: tc %v, %d answers", a.tc, len(a.answers))
	}
}

func TestBadMessages(t *testing.T) {
	z := zone()
	for _, msg := range [][]byte{nil, {1, 2, 3}, query("a.nothing.", typeA, false)[:15]} {
		out := z.Handle(msg, true)
		if out != nil && out[3]&0xF != rcodeFormErr {
			t.Errorf("%v: rcode %d", msg, out[3]&0xF)
		}
	}
	loop := []byte{0x12, 0x34, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0xC0, 12, 0, 1, 0, 1}
	if out := z.Handle(loop, true); out[3]&0xF != rcodeFormErr {
		t.Error("pointer loop answered")
	}
}

// TestGoResolver asks through Go's own resolver, over a pipe.
func TestGoResolver(t *testing.T) {
	z := zone()
	r := &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
		a, b := net.Pipe()
		go z.ServeConn(b)
		return a, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	addrs, err := r.LookupHost(ctx, "web.nothing.")
	sort.Strings(addrs)
	if err != nil || strings.Join(addrs, ",") != "10.0.0.1,10.0.0.2" {
		t.Fatalf("LookupHost %v %v", addrs, err)
	}
	_, srvs, err := r.LookupSRV(ctx, "http", "tcp", "web.nothing.")
	if err != nil || len(srvs) != 2 || srvs[0].Port < 20000 {
		t.Fatalf("LookupSRV %v %v", srvs, err)
	}
	_, err = r.LookupHost(ctx, "nope.nothing.")
	var de *net.DNSError
	if !errors.As(err, &de) || !de.IsNotFound {
		t.Fatalf("nope: %v", err)
	}
}

// A name is at most 255 octets on the wire, and a dot inside a label
// isn't the dot between two.
func TestOddNames(t *testing.T) {
	z := zone()
	long := strings.Repeat(strings.Repeat("a", 60)+".", 5) + "nothing."
	if out := z.Handle(query(long, typeA, false), true); out[3]&0xF != rcodeFormErr {
		t.Errorf("a name of %d octets: rcode %d, %d bytes back", len(long), out[3]&0xF, len(out))
	}
	// One label "web.nothing" isn't web.nothing.
	one := []byte{0x12, 0x34, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0}
	one = append(one, 11)
	one = append(one, "web.nothing"...)
	one = append(one, 0, 0, 1, 0, 1)
	if a := parse(t, z.Handle(one, true)); a.rcode == rcodeOK && len(a.answers) != 0 {
		t.Errorf(`the one label "web.nothing": %+v`, a)
	}
}

// A zone that's updated over and over holds the records a new one makes
// from the same nodes and instances, whatever changed in between: it
// makes them again only when what they're made from did.
func TestUpdateMatchesAFreshZone(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	var nodes []*spec.Node
	var instances []*spec.Instance
	for i := range 4 {
		nodes = append(nodes, &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: fmt.Sprintf("n%d", i)}, Status: spec.NodeStatus{IP: fmt.Sprintf("10.0.0.%d", i+1)}})
	}
	for i := range 8 {
		instances = append(instances, &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: fmt.Sprintf("web-%d", i), Owner: "Service/web"},
			Spec:   spec.InstanceSpec{Node: fmt.Sprintf("n%d", i%4), Desired: spec.DesiredRun, Ports: map[string]int{"http": 20000 + i}},
			Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}})
	}
	z := New("", 0)
	z.Update(nodes, instances)
	made, kept := 0, 0
	for step := range 2000 {
		// One change, to a copy: what a zone is given isn't changed.
		shows := true
		if rng.Intn(4) == 0 {
			i := rng.Intn(len(nodes))
			c := *nodes[i]
			switch rng.Intn(3) {
			case 0:
				c.Status.IP = fmt.Sprintf("10.0.%d.%d", rng.Intn(2), i+1)
			case 1:
				c.Name = fmt.Sprintf("n%d", rng.Intn(6))
			default:
				c.Status.Ready, shows = !c.Status.Ready, false
			}
			nodes = slices.Clone(nodes)
			nodes[i] = &c
		} else {
			i := rng.Intn(len(instances))
			c := *instances[i]
			switch rng.Intn(12) {
			case 0:
				c.Status.Ready = !c.Status.Ready
			case 1:
				c.Status.Phase = []string{spec.PhaseRunning, spec.PhasePending, spec.PhaseFailed}[rng.Intn(3)]
			case 2:
				c.Spec.Desired = []string{spec.DesiredRun, spec.DesiredStop}[rng.Intn(2)]
			case 3:
				c.Spec.Node = fmt.Sprintf("n%d", rng.Intn(6))
			case 4:
				c.Spec.Ports = map[string]int{"http": 20000 + rng.Intn(4)}
				if rng.Intn(2) == 0 {
					c.Spec.Ports["metrics"] = 9000 + rng.Intn(2)
				}
			case 5:
				c.Status.Roles = [][]string{nil, {"primary"}, {"replica"}, {"primary", "sync"}}[rng.Intn(4)]
			case 6:
				c.Owner = []string{"Service/web", "Service/api", "Job/once"}[rng.Intn(3)]
			case 7:
				c.Name = fmt.Sprintf("web-%d", rng.Intn(12))
			case 8:
				instances = append(slices.Clone(instances), &c)
				i = len(instances) - 1
				c.Name = fmt.Sprintf("more-%d", step)
			case 9:
				if len(instances) > 3 {
					instances = slices.Delete(slices.Clone(instances), i, i+1)
					i = -1
				}
			default:
				c.Status.Restarts, c.Status.Message, shows = step, fmt.Sprint("step ", step), false
			}
			if i >= 0 {
				instances = slices.Clone(instances)
				instances[i] = &c
			}
		}
		before := z.data.Load()
		z.Update(nodes, instances)
		fresh := New("", 0)
		fresh.Update(nodes, instances)
		if got, want := z.data.Load(), fresh.data.Load(); !reflect.DeepEqual(got, want) {
			t.Fatalf("step %d: the zone has\n %+v\na fresh one\n %+v", step, got, want)
		}
		if z.data.Load() == before {
			kept++
		} else {
			made++
			if !shows {
				t.Fatalf("step %d: the records were made again for a change they don't show", step)
			}
		}
	}
	if made < 200 || kept < 200 {
		t.Fatalf("made %d times, kept %d: the test wants plenty of both", made, kept)
	}
}
