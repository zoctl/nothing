package ctrl

import (
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

func TestWorkerNetworkLostConfig(t *testing.T) {
	n := &spec.Node{Meta: spec.Meta{Name: "worker"}, Status: spec.NodeStatus{Ready: true, Enrolled: true}}
	v := &View{LeaderSince: time.Now()}
	if v.workerBlock(n) == "" {
		t.Fatal("missing config turned enrolled worker into ordinary capacity")
	}
	n.Status.Enrolled = false
	if v.workerBlock(n) != "" {
		t.Fatal("blocked ordinary worker")
	}
}
