package dns

import (
	"net"
	"testing"
	"time"
)

func TestProbeRole(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	a.SetDeadline(time.Now().Add(time.Second))
	z := zone()
	go z.ServeConn(b)
	const name = "primary.pg.nothing."
	ips, err := ask(a, name, typeA, true)
	if err != nil || len(ips) != 1 || ips[0].String() != "10.0.0.1" {
		t.Fatal(ips, err)
	}
	if ips, err := ask(a, name, typeAAAA, false); err != nil || len(ips) != 0 {
		t.Fatal(ips, err)
	}
	if _, err := ask(a, "missing.pg.nothing.", typeA, false); err == nil {
		t.Fatal("accepted NXDOMAIN")
	}
	msg := z.Handle(query(name, typeA, false), false)
	check := func(m []byte, auth bool) error { _, err := probeAnswers(m, 0x1234, name, typeA, auth); return err }
	for i := range msg {
		if check(msg[:i], true) == nil {
			t.Fatalf("accepted %d bytes", i)
		}
	}
	for _, i := range []int{0, 2, 5, 13, len(msg) - 6} {
		bad := append([]byte(nil), msg...)
		bad[i] ^= 2
		if check(bad, true) == nil {
			t.Errorf("accepted changed byte %d", i)
		}
	}
	msg[2] &^= 4
	if check(msg, true) == nil || check(msg, false) != nil {
		t.Fatal("authoritative check")
	}
}
