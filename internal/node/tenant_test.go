package node

import (
	"os"
	"strings"
	"testing"
)

func TestTenantContainer(t *testing.T) {
	ctr, path := fakeCLI(t, "ctr")
	c := containerd{ctr: ctr, namespace: "test"}
	l := &launch{ID: "example", Dir: t.TempDir(), Image: "example.com/image", User: "65532:65532", isolated: true}
	if _, err := c.Start(l); err == nil {
		t.Fatal("missing cgroup")
	}
	l.Cgroup = &cgroup{rel: "work"}
	l.Mounts = []mount{{Host: "/tmp", Path: "/work"}}
	if _, err := c.Start(l); err == nil {
		t.Fatal("mount")
	}
	l.Mounts = nil
	h, err := c.Start(l)
	if err != nil {
		t.Fatal(err)
	}
	<-h.exited
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	args := strings.SplitN(string(data), "\n", 2)[0]
	if strings.Contains(args, "--mount") || strings.Contains(args, "--net-host") || !strings.Contains(args, "--user 65532:65532 --cgroup work/example") {
		t.Fatal(args)
	}
}
