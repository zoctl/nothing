package ctrl

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// A dynamic port never lands on a static one of the same instance, and
// two instances on a node never share one.
func TestPortsDontClash(t *testing.T) {
	s := newSim(t, "n1")
	s.apply(`
kind: Service
name: web
spec:
  replicas: 2
  run: {exec: x}
  ports: [a, {name: b, port: 20000}, c]
`)
	s.tick(time.Second)
	live := s.instances("Service/web")
	if len(live) != 1 {
		t.Fatalf("%d instances; the static port fits once per node", len(live))
	}
	seen := map[int]string{}
	for name, p := range live[0].Spec.Ports {
		if other, ok := seen[p]; ok {
			t.Fatalf("ports %s and %s are both %d", name, other, p)
		}
		seen[p] = name
	}
	if live[0].Spec.Ports["b"] != 20000 {
		t.Fatalf("ports %v", live[0].Spec.Ports)
	}
}

// With the dynamic range used up a node takes no more, instead of handing
// out a port past the range, twice.
func TestPortsRunOut(t *testing.T) {
	s := newSim(t, "n1")
	v, _ := Load(s.st)
	n := v.Nodes["n1"]
	hog := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "hog"},
		Spec:   spec.InstanceSpec{Node: "n1", Desired: spec.DesiredRun, Ports: map[string]int{}},
		Status: spec.InstanceStatus{Phase: spec.PhaseRunning}}
	for p := PortMin; p < PortMax; p++ {
		hog.Spec.Ports[strconv.Itoa(p)] = p
	}
	v.Instances["hog"] = hog
	one := &spec.Template{Ports: []spec.Port{{Name: "a"}}}
	two := &spec.Template{Ports: []spec.Port{{Name: "a"}, {Name: "b"}}}
	if why := v.fits(n, one); why != "" {
		t.Fatalf("one port left, yet: %s", why)
	}
	if got := v.ports("n1", one); got["a"] != PortMax {
		t.Fatalf("ports %v", got)
	}
	if why := v.fits(n, two); !strings.Contains(why, "ports") {
		t.Fatalf("two ports with one left: %q", why)
	}
}
