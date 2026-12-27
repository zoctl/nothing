package agent

import (
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/zoctl/nothing/internal/node"
)

func TestHandoffConfig(t *testing.T) {
	ca := write(t, "ca", "first")
	c := Config{TLS: &TLS{CA: ca}, Token: "fixture", RequireEmptyCgroup: true, Runtimes: []string{"exec"}, DNS: &Listen{Listen: "off"}}
	id, err := handoffConfig(&c, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.TLS = nil },
		func(c *Config) { c.TLS = &TLS{CA: ca, Plain: true} },
		func(c *Config) { c.RequireEmptyCgroup = false },
		func(c *Config) { c.Runtimes = nil },
		func(c *Config) { c.Runtimes = []string{"exec", "containerd"} },
		func(c *Config) { c.DNS = nil },
		func(c *Config) { c.Ingress = &Listen{} },
		func(c *Config) { c.TCPRoutes = []TCPRoute{{}} },
	} {
		bad := c
		change(&bad)
		if _, err := handoffConfig(&bad, nil); err == nil {
			t.Fatal("accepted incompatible configuration")
		}
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.Token += "2" },
		func(c *Config) { c.Name = "other" },
		func(c *Config) { c.TLS = &TLS{CA: write(t, "ca", "second")} },
	} {
		changed := c
		change(&changed)
		if got, err := handoffConfig(&changed, nil); err != nil || got == id {
			t.Fatal("config change missed")
		}
	}
	if err := os.WriteFile(ca, []byte("second"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := handoffConfig(&c, nil); err != nil || got == id {
		t.Fatal("CA replacement missed")
	}
}

func TestHandoffContainerdConfig(t *testing.T) {
	c := Config{TLS: &TLS{CA: write(t, "ca", "test")}, Token: "fixture", RequireEmptyCgroup: true, Runtimes: []string{"containerd"}, DNS: &Listen{Listen: "off"}}
	if err := json.Unmarshal([]byte(`{"containerd":{"ctr":"/usr/bin/ctr","namespace":"isolated"}}`), &c); err != nil {
		t.Fatal(err)
	}
	if _, err := handoffConfig(&c, nil); err != nil {
		t.Fatal(err)
	}
	c.Runtimes = []string{"exec", "containerd"}
	if _, err := handoffConfig(&c, nil); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"", "k8s.io", "default", "../bad", "isolated"} {
		c.Containerd.Namespace = ns
		if ns == "isolated" {
			c.Containerd.Ctr = "ctr"
		}
		if _, err := handoffConfig(&c, nil); err == nil {
			t.Fatal("allowed shared namespace or unpinned ctr")
		}
	}
}

func TestHandoffTarget(t *testing.T) {
	control := write(t, "version", "v2")
	old, err := os.Stat(control)
	if err != nil {
		t.Fatal(err)
	}
	name := write(t, "image", "new")
	if err := os.Chmod(name, 0700); err != nil {
		t.Fatal(err)
	}
	image, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer image.Close()
	fi, err := image.Stat()
	if err != nil {
		t.Fatal(err)
	}
	for _, stamp := range []string{"", handoffStamp(old, "v2"), handoffStamp(fi, "v1"), binaryStamp(fi, "v2"), handoffStamp(fi, "v2")} {
		if err := os.WriteFile(control+".handoff", []byte(stamp), 0600); err != nil {
			t.Fatal(err)
		}
		got, err := handoffTarget(image, old, "v1", control, handoffCapability(false, false, false))
		if stamp == handoffStamp(fi, "v2") {
			if err != nil || got != stamp {
				t.Fatal("target refused", err)
			}
		} else if err == nil {
			t.Fatal("wrong image accepted")
		}
	}
	if _, err := handoffTarget(image, old, "v1", control, handoffCapability(true, false, false)); err == nil {
		t.Fatal("accepted exec-only target for containerd")
	}
	if err := os.WriteFile(control+".handoff-ctr", []byte(handoffStamp(fi, "v2")), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := handoffTarget(image, old, "v1", control, handoffCapability(true, false, false)); err != nil {
		t.Fatal(err)
	}
	for _, attached := range []bool{false, true} {
		if _, err := handoffTarget(image, old, "v1", control, handoffCapability(attached, true, false)); err == nil {
			t.Fatal("accepted target without socket handoff support")
		}
	}
	if err := os.WriteFile(control+".handoff-sockets", []byte(handoffStamp(fi, "v2")), 0600); err != nil {
		t.Fatal(err)
	}
	for _, attached := range []bool{false, true} {
		if _, err := handoffTarget(image, old, "v1", control, handoffCapability(attached, true, false)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := handoffTarget(image, old, "v1", control, handoffCapability(true, true, true)); err == nil {
		t.Fatal("accepted single-child target")
	}
	if _, err := handoffTarget(image, old, "v1", control, fallbackCapability); err == nil {
		t.Fatal("accepted unguarded target")
	}
	if err := os.WriteFile(control+fallbackCapability, []byte(handoffStamp(fi, "v2")), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := handoffTarget(image, old, "v1", control, fallbackCapability); err != nil {
		t.Fatal(err)
	}
	if _, err := handoffTarget(image, fi, "v1", control, ".handoff"); err == nil {
		t.Fatal("same image")
	}
	if _, err := handoffTarget(image, old, "v2", control, ".handoff"); err == nil {
		t.Fatal("same version")
	}
}

func TestHandoffPipe(t *testing.T) {
	for _, pair := range []string{"", "1:3", "4:4", "5:", "a:b"} {
		if _, err := readHandoff(pair); err == nil {
			t.Fatal(pair)
		}
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	out := int(r.Fd())
	x := handoffState{Parent: os.Getpid(), Service: "web", Stamp: "v2", Child: node.Transfer{PID: 42, PassOutputs: func(pass func([]int) error) error { return pass([]int{out}) }}}
	x.Config[0] = 9
	err = x.pass(func(pair string) error {
		// readHandoff takes ownership, so read a separate duplicate in this process.
		left, right, _ := strings.Cut(pair, ":")
		fd, _ := strconv.Atoi(left)
		dup, err := syscall.Dup(fd)
		if err != nil {
			return err
		}
		got, err := readHandoff(strconv.Itoa(dup) + ":" + right)
		if err != nil {
			return err
		}
		if got.Parent != x.Parent || got.Config != x.Config || got.Service != x.Service || got.Child.PID != 42 || got.Child.FD != out {
			t.Fatal("state changed")
		}
		return syscall.ENOENT
	})
	if !errors.Is(err, syscall.ENOENT) {
		t.Fatal(err)
	}
	x.Child.Peers = []node.Transfer{{PID: 43}}
	x.Child.PassOutputs = func(pass func([]int) error) error { return pass([]int{out, int(w.Fd())}) }
	if err := x.pass(func(pairs string) error {
		var copies []string
		for _, pair := range strings.Split(pairs, ",") {
			left, right, _ := strings.Cut(pair, ":")
			fd, _ := strconv.Atoi(left)
			dup, err := syscall.Dup(fd)
			if err != nil {
				return err
			}
			copies = append(copies, strconv.Itoa(dup)+":"+right)
		}
		got, err := readHandoff(strings.Join(copies, ","))
		if err != nil {
			return err
		}
		if got.Child.PID != 42 || len(got.Child.Peers) != 1 || got.Child.Peers[0].PID != 43 || got.Child.Peers[0].FD != int(w.Fd()) {
			t.Fatal("lost peer")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	x.Service = strings.Repeat("x", handoffLimit)
	if x.pass(func(string) error { return nil }) == nil {
		t.Fatal("oversized state")
	}
}
