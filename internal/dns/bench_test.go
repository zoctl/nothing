package dns

import (
	"fmt"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

func benchData(services int) ([]*spec.Node, []*spec.Instance) {
	var nodes []*spec.Node
	var instances []*spec.Instance
	for i := range 10 {
		nodes = append(nodes, &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: fmt.Sprintf("node%d", i)},
			Status: spec.NodeStatus{IP: fmt.Sprintf("10.0.0.%d", i+1), Ready: true}})
	}
	for i := range services {
		for j := range 3 {
			in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: fmt.Sprintf("svc%d-%05d", i, j), Owner: fmt.Sprintf("Service/svc%d", i)},
				Spec:   spec.InstanceSpec{Node: fmt.Sprintf("node%d", (i+j)%10), Desired: spec.DesiredRun, Ports: map[string]int{"http": 20000 + i*3 + j, "metrics": 25000 + i*3 + j}},
				Status: spec.InstanceStatus{Phase: spec.PhaseRunning, Ready: true}}
			if j == 0 {
				in.Status.Roles = []string{"primary"}
			}
			instances = append(instances, in)
		}
	}
	return nodes, instances
}

// What every agent does with every watch.
func BenchmarkUpdate(b *testing.B) {
	nodes, instances := benchData(100)
	z := New("", 0)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		// A change that shows in no record, as most are.
		c := *instances[42]
		c.Status.Restarts = i
		instances[42] = &c
		z.Update(nodes, instances)
	}
}

// A watch after a change the records show: an instance is ready, or not.
func BenchmarkUpdateChanged(b *testing.B) {
	nodes, instances := benchData(100)
	z := New("", 0)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		c := *instances[42]
		c.Status.Ready = i%2 == 0
		instances[42] = &c
		z.Update(nodes, instances)
	}
}

func BenchmarkHandle(b *testing.B) {
	nodes, instances := benchData(100)
	z := New("", 0)
	z.Update(nodes, instances)
	for _, q := range []struct {
		name string
		msg  []byte
	}{
		{"A", query("svc42.nothing.", typeA, true)},
		{"SRV", query("_http._tcp.svc42.nothing.", typeSRV, true)},
		{"NXDOMAIN", query("nope.nothing.", typeA, true)},
		{"elsewhere", query("example.com.", typeA, true)},
	} {
		b.Run(q.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				z.Handle(q.msg, true)
			}
		})
	}
}
