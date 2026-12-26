package dns

import (
	"encoding/binary"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestFreshZone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		z := NewFresh("")
		if !z.NeedsLeader() {
			t.Fatal("fresh zone needs full watches")
		}
		nodes := []*spec.Node{{Meta: spec.Meta{Name: "n"}, Status: spec.NodeStatus{Ready: true, IP: "10.0.0.1"}}}
		check := func(fresh bool) {
			t.Helper()
			for _, udp := range []bool{false, true} {
				for _, name := range []string{"n.node.nothing.", "absent.nothing."} {
					msg := z.Handle(query(name, typeA, false), udp)
					a := parse(t, msg)
					if !fresh {
						if a.rcode != rcodeServFail || a.ns != 0 || len(a.answers) != 0 {
							t.Fatal(name, a)
						}
						continue
					}
					_, off, _ := readQuestion(msg, 12)
					_, off, err := readName(msg, off)
					if err != nil || binary.BigEndian.Uint32(msg[off+4:]) != 0 {
						t.Fatal("cacheable answer", name)
					}
					if name == "absent.nothing." {
						if a.rcode != 3 || a.ns != 1 || binary.BigEndian.Uint32(msg[len(msg)-4:]) != 0 {
							t.Fatal(a)
						}
					} else if a.rcode != 0 || strings.Join(a.answers, ",") != "10.0.0.1" {
						t.Fatal(a)
					}
				}
			}
		}
		check(false)
		z.Update(nodes, nil)
		check(false)
		z.UpdateFrom(nodes, nil, time.Now())
		check(true)
		time.Sleep(15 * time.Second)
		check(false)
		z.UpdateFrom(nodes, nil, time.Now())
		check(true)
		z.Update(nodes, nil)
		check(false)
	})
}

func TestSingleRole(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		z := New("cluster.example.", 60, "primary.pg")
		const name = "primary.pg.cluster.example."
		const srv = "_sql._tcp." + name
		nodes := []*spec.Node{{Meta: spec.Meta{Name: "n"}, Status: spec.NodeStatus{IP: "10.0.0.1", Ready: true}}}
		in := &spec.Instance{Meta: spec.Meta{Owner: "Service/pg", Name: "pg-0"},
			Spec:   spec.InstanceSpec{Node: "n", Desired: spec.DesiredRun, Ports: map[string]int{"sql": 5432}},
			Status: spec.InstanceStatus{Ready: true, Phase: spec.PhaseRunning, Roles: []string{"primary", "reader"}}}
		instances := []*spec.Instance{in}
		check := func(q string, tp uint16, want string, ttl uint32) {
			t.Helper()
			msg := z.Handle(query(q, tp, false), true)
			a := parse(t, msg)
			if !a.aa || a.rcode != 0 || strings.Join(a.answers, ",") != want {
				t.Fatalf("%s type %d: %+v", q, tp, a)
			}
			_, off, err := readQuestion(msg, 12)
			if err != nil {
				t.Fatal(err)
			}
			_, off, err = readName(msg, off)
			if err != nil || binary.BigEndian.Uint32(msg[off+4:]) != ttl {
				t.Fatalf("wrong TTL for %s", q)
			}
			if want == "" && (a.ns != 1 || binary.BigEndian.Uint32(msg[len(msg)-4:]) != 0) {
				t.Fatal("cacheable negative answer")
			}
		}
		blocked := func() {
			t.Helper()
			for _, q := range [][]byte{query(name, typeA, false), query(name, typeAAAA, false), query(srv, typeSRV, false), query(name, typeANY, false)} {
				for _, udp := range []bool{true, false} {
					a := parse(t, z.Handle(q, udp))
					if a.rcode != rcodeServFail || len(a.answers) != 0 || a.ns != 0 {
						t.Fatalf("expected SERVFAIL: %+v", a)
					}
				}
			}
		}
		update := func() { z.UpdateFrom(nodes, instances, time.Now()) }
		blocked()
		z.Update(nodes, instances)
		blocked()
		update()
		check(strings.ToUpper(name), typeA, "10.0.0.1", 0)
		check(srv, typeSRV, "pg-0.pg.cluster.example.:5432", 0)
		check(name, typeAAAA, "", 0)
		time.Sleep(14 * time.Second)
		update() // identical records renew the deadline
		time.Sleep(14 * time.Second)
		check(name, typeA, "10.0.0.1", 0)
		time.Sleep(time.Second)
		blocked()
		check("reader.pg.cluster.example.", typeA, "10.0.0.1", 60)
		check("pg.cluster.example.", typeA, "10.0.0.1", 60)
		if _, err := probeAnswers(z.Handle(query(name, typeA, false), false), 0x1234, name, typeA, true); err == nil || !strings.Contains(err.Error(), "code 2") {
			t.Fatalf("probe: %v", err)
		}
		nodes[0].Status.Ready = false
		update()
		blocked()
		nodes[0].Status.Ready = true
		update()
		check(name, typeA, "10.0.0.1", 0)
		other := *in
		other.Name = "pg-1"
		instances = append(instances, &other)
		update()
		blocked() // same IP, two claimants
		other.Spec.Node = "missing"
		update()
		blocked()
		other.Status.Roles = nil
		in.Status.Roles = nil
		update()
		blocked()
		other.Spec.Node = "n"
		other.Status.Roles = []string{"primary"}
		nodes[0].Status.IP = "fd00::1"
		update()
		check(name, typeAAAA, "fd00::1", 0)
		check(srv, typeSRV, "pg-1.pg.cluster.example.:5432", 0)
		z.Update(nodes, instances)
		blocked()
		in.Name = "primary" // collision with an instance name
		update()
		blocked()
	})
}
