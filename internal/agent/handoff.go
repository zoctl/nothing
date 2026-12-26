package agent

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func handoffStamp(fi os.FileInfo, version string) string {
	return "handoff-v1:" + binaryStamp(fi, version)
}

type handoffState struct {
	Parent         int
	Service, Stamp string
	Config         [32]byte
	Child          node.Transfer
}

// Compare the effective supervisor config, including the resolved token and
// cluster trust roots. Only a private pipe carries the digest across exec.
func handoffConfig(c *Config, activated *sockets) ([32]byte, error) {
	ctr := c.Containerd
	attached := slices.Equal(c.Runtimes, []string{spec.RuntimeContainerd}) && ctr != nil && filepath.IsAbs(ctr.Ctr) && spec.ValidName(ctr.Namespace, 63) == nil && ctr.Namespace != "default" && ctr.Namespace != "k8s.io"
	if c.TLS == nil || c.TLS.Plain || server.IsWorkerToken(c.Token) || !c.RequireEmptyCgroup || !(slices.Equal(c.Runtimes, []string{spec.RuntimeExec}) || attached) || c.DNS == nil || len(c.TCPRoutes) != 0 {
		return [32]byte{}, errors.New("handoff needs full node TLS without plain, requireEmptyCgroup, only exec or only containerd with absolute ctr and private namespace, and no TCP routes")
	}
	if activated == nil && (c.DNS.Listen != "off" || c.Ingress != nil) || activated != nil && !activated.complete(c) {
		return [32]byte{}, errors.New("handoff needs systemd socket activation for DNS or ingress")
	}
	ca, err := os.ReadFile(c.TLS.CA)
	if err != nil {
		return [32]byte{}, err
	}
	b, err := json.Marshal(c)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(append(b, ca...)), nil
}

// RunHandoff is an explicit alternative to slots and idle upgrades. Keep
// this flag in argv across exec: an incompatible CLI must not cold-start
// and sweep the child while trying to adopt it.
func RunHandoff(ctx context.Context, config, version, service, inherit string) error {
	if runtime.GOOS != "linux" || os.Geteuid() != 0 || version == "" || !filepath.IsAbs(config) || os.Getenv("NOTHING_UPGRADE_IDLE") != "" {
		return errors.New("handoff requires a Linux root supervisor, absolute config path and no idle upgrades")
	}
	var incoming *handoffState
	if inherit != "" {
		x, err := readHandoff(inherit)
		if err != nil {
			return err
		}
		incoming = x
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	self := runningBinary()
	fi, err := os.Stat(exe)
	if err != nil || self == nil || !os.SameFile(self, fi) {
		return errors.New("supervisor executable changed")
	}
	c, err := Load(config)
	if err != nil {
		return errors.New("cannot load supervisor config")
	}
	activated, err := supervisorSockets(c, "supervisor", true)
	if err != nil {
		return err
	}
	if activated != nil {
		defer activated.close()
	}
	id, err := handoffConfig(c, activated)
	if err != nil {
		return err
	}
	requests := make(chan os.Signal, 1)
	signal.Notify(requests, syscall.SIGUSR2)
	defer signal.Stop(requests)
	h := &node.Handoff{Service: service, Request: requests}
	if incoming != nil {
		if incoming.Parent != os.Getpid() || incoming.Service != service || incoming.Config != id || incoming.Stamp != handoffStamp(self, version) || !liveControl(exe, controlVersion) {
			return errors.New("handoff target, control or config changed")
		}
		h.Incoming = &incoming.Child
	}
	h.Replace = func(ctx context.Context, child node.Transfer) error {
		fresh, err := Load(config)
		if err != nil {
			return errors.New("cannot reload supervisor config")
		}
		now, err := handoffConfig(fresh, activated)
		if err != nil || now != id {
			return errors.New("supervisor config changed")
		}
		image, err := os.Open(exe)
		if err != nil {
			return err
		}
		defer image.Close()
		// Pin the open executable, not the path a later install could replace.
		path := fmt.Sprintf("/proc/self/fd/%d", image.Fd())
		target, err := handoffTarget(image, self, version, controlVersion, child.Container.ID != "", activated != nil)
		if err != nil {
			return err
		}
		if !liveControl(path, controlVersion) {
			return errors.New("control is not running the target executable")
		}
		x := handoffState{Parent: os.Getpid(), Service: service, Config: id, Stamp: target, Child: child}
		args := []string{exe, "agent", "-part", "supervisor", "-config", config, "-handoff", service, "-inherit"}
		env := os.Environ()
		return x.pass(func(fds string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return activated.pass(env, func(env []string) error {
				return syscall.Exec(path, append(args, fds), env)
			})
		})
	}
	return servePart(ctx, c, version, "supervisor", nil, h, activated, nil)
}

func handoffTarget(image *os.File, self os.FileInfo, version, control string, attached, sockets bool) (string, error) {
	fi, err := image.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm()&0111 == 0 || os.SameFile(self, fi) {
		return "", errors.New("expected a different installed executable")
	}
	b, err := os.ReadFile(control)
	if err != nil || len(b) == 0 || string(b) == version || string(b) == "supervisor-only" {
		return "", errors.New("expected a different control version")
	}
	want := handoffStamp(fi, string(b))
	capability := ".handoff"
	if sockets {
		capability = ".handoff-sockets" // supports both exec and attached ctr
	} else if attached {
		capability = ".handoff-ctr"
	}
	stamp, err := os.ReadFile(control + capability)
	if err != nil || string(stamp) != want {
		return "", errors.New("control has not confirmed handoff support for this executable")
	}
	return want, nil
}

// Write before pausing log copying. The record fits in one Linux PIPE_BUF
// write, so there's no need for a concurrent reader or a state file.
const handoffLimit = 4096

func (x *handoffState) pass(exec func(string) error) error {
	b, err := json.Marshal(x)
	if err != nil || len(b) > handoffLimit {
		return errors.New("invalid handoff record")
	}
	r, w, err := os.Pipe()
	if err != nil {
		return err
	}
	defer r.Close()
	_, err = w.Write(b)
	w.Close()
	if err != nil {
		return err
	}
	state := int(r.Fd())
	return x.Child.PassOutput(func(output int) error {
		// PassOutput holds ForkLock through the two dups and exec.
		fd, err := syscall.Dup(state)
		if err != nil {
			return err
		}
		defer syscall.Close(fd)
		if fd < 3 {
			return errors.New("missing standard descriptors")
		}
		return exec(strconv.Itoa(fd) + ":" + strconv.Itoa(output))
	})
}

func readHandoff(fds string) (*handoffState, error) {
	left, right, _ := strings.Cut(fds, ":")
	fd, e := strconv.Atoi(left)
	out, f := strconv.Atoi(right)
	if e != nil || f != nil || fd < 3 || out < 3 || fd == out {
		return nil, errors.New("invalid handoff descriptors")
	}
	syscall.CloseOnExec(fd)
	syscall.CloseOnExec(out)
	defer syscall.Close(fd)
	var st syscall.Stat_t
	if syscall.Fstat(fd, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO || syscall.SetNonblock(fd, true) != nil {
		return nil, errors.New("expected private handoff pipe")
	}
	var x handoffState
	var b [handoffLimit + 1]byte
	n, err := syscall.Read(fd, b[:])
	if err != nil || n > handoffLimit || json.Unmarshal(b[:n], &x) != nil {
		return nil, errors.New("invalid handoff record")
	}
	if n, err := syscall.Read(fd, b[:]); err != nil || n != 0 {
		return nil, errors.New("unfinished handoff record")
	}
	x.Child.FD = out
	return &x, nil
}
