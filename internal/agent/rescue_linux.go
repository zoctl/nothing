package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/privatefs"
	"github.com/zoctl/nothing/internal/spec"
)

// RunRescue keeps the main process alive as the nearest subreaper. The
// supervisor can die once; neither a disk record nor a PID authorizes rescue.
func RunRescue(ctx context.Context, config, version, service string, child bool) error {
	return runGuard(ctx, config, version, service, "", child, false)
}

// RunFallback keeps the previous image alive across one planned exec. The
// parent never reloads code from the replaced path to perform a takeover.
func RunFallback(ctx context.Context, config, version, service, inherit string, child bool) error {
	return runGuard(ctx, config, version, service, inherit, child, true)
}

func runGuard(ctx context.Context, config, version, service, inherit string, child, fallback bool) error {
	if child {
		for fd := 3; fd <= 5; fd++ {
			syscall.CloseOnExec(fd)
		}
	}
	if os.Geteuid() != 0 || version == "" || !filepath.IsAbs(config) || os.Getenv("NOTHING_UPGRADE_IDLE") != "" || os.Getenv("NOTHING_SUPERVISOR_SOCKETS") != "" || os.Getenv("LISTEN_PID") != "" || os.Getenv("LISTEN_FDS") != "" {
		return errors.New("guarded supervisor requires root, absolute config path, no idle upgrades or socket activation")
	}
	load := func() (*Config, [32]byte, error) {
		c, err := Load(config)
		if err != nil || !fallback && len(c.Runtimes) != 1 {
			return nil, [32]byte{}, errors.New("invalid guarded supervisor config or runtime count")
		}
		id, err := handoffConfig(c, nil)
		return c, id, err
	}
	c, id, err := load()
	if err != nil {
		return err
	}
	self := runningBinary()
	exe, err := os.Executable()
	if err != nil || self == nil {
		return errors.New("cannot identify supervisor executable")
	}
	current := func() bool {
		fi, err := os.Stat(exe)
		return err == nil && os.SameFile(fi, self) && liveControl(exe, controlVersion)
	}
	if !current() {
		return errors.New("guard needs control running the installed supervisor binary")
	}
	h := &node.Handoff{Service: service, Rescue: !fallback}
	stamp := handoffStamp(self, version)
	if child {
		cred, err := syscall.GetsockoptUcred(3, syscall.SOL_SOCKET, syscall.SO_PEERCRED)
		if err != nil || cred.Uid != 0 || int(cred.Pid) != os.Getppid() {
			return errors.New("missing rescue parent")
		}
		sock := os.NewFile(3, "rescue-child")
		defer sock.Close()
		listener := os.NewFile(4, "supervisor-socket")
		defer listener.Close()
		lock := os.NewFile(5, "supervisor-lock")
		defer lock.Close()
		ln, err := net.FileListener(listener)
		if err != nil {
			return err
		}
		defer ln.Close()
		if ln.Addr().Network() != "unix" || ln.Addr().String() != supervisorSocket {
			return errors.New("guard listener changed")
		}
		if inherit == "" {
			var expected [33]byte
			if n, err := sock.Read(expected[:]); err != nil || n != len(id) || [32]byte(expected[:32]) != id {
				return errors.New("guard configuration changed")
			}
		}
		if fallback {
			return guardedHandoff(ctx, config, version, service, inherit, c, sock, ln)
		}
		h.BeforeSync = func(index uint64) error { return sendFloor(sock, index) }
		h.Replace = func(_ context.Context, x node.Transfer) error {
			return sendRescue(sock, &handoffState{Parent: os.Getpid(), Stamp: stamp, Service: service, Config: id, Child: x})
		}
		return servePart(ctx, c, version, "supervisor", nil, h, nil, ln)
	}
	lock, err := privatefs.LockDir(filepath.Dir(supervisorSocket), "supervisor")
	if err != nil {
		return err
	}
	defer lock.Close()
	ln, err := listenSupervisor(supervisorSocket)
	if err != nil {
		return err
	}
	defer ln.Close()
	file, err := ln.(*net.UnixListener).File()
	if err != nil {
		return err
	}
	defer file.Close()
	parent, peer, err := rescuePair()
	if err != nil {
		return err
	}
	defer parent.Close()
	defer peer.Close()
	if _, err := parent.Write(id[:]); err != nil {
		return err
	}
	cmd := exec.Command("/proc/self/exe", "agent", "-part", "supervisor", "-config", config, "-rescue", service, "-rescue-child")
	if fallback {
		cmd = exec.Command("/proc/self/exe", "agent", "-part", "supervisor", "-config", config, "-handoff", service, "-fallback", "-fallback-child")
	}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.ExtraFiles = []*os.File{peer, file, lock}
	record, err := guardSupervisor(ctx, cmd, parent, fallback)
	if err != nil || record == nil {
		return err
	}
	defer record.close()
	fresh, now, err := load()
	x := &record.state
	if err != nil || now != id || x.Config != id || x.Parent != cmd.Process.Pid || x.Service != service || ctx.Err() != nil {
		return errors.New("takeover refused: supervisor or config changed")
	}
	if fallback {
		image, err := os.Open(exe)
		if err != nil {
			return err
		}
		defer image.Close()
		target, err := handoffTarget(image, self, version, controlVersion, fallbackCapability)
		if err != nil || target != x.Stamp || !liveControl(fmt.Sprintf("/proc/self/fd/%d", image.Fd()), controlVersion) {
			return errors.New("fallback refused: control or target changed")
		}
	} else if !current() || x.Stamp != stamp {
		return errors.New("rescue refused: control changed")
	}
	// Check each attached client before running even a version probe.
	for _, task := range append([]node.Transfer{x.Child}, x.Child.Peers...) {
		if task.Container.ID != "" && (fresh.Containerd == nil || !sameRescueClient(fresh.Containerd.Ctr, task.PID)) {
			return errors.New("takeover refused: attached ctr executable changed")
		}
	}
	if !fallback && fresh.Runtimes[0] == spec.RuntimeContainerd && x.Child.Container.ID == "" {
		return errors.New("rescue refused: missing attached client")
	}
	if _, err := record.take(); err != nil {
		return fmt.Errorf("rescue refused: %w", err)
	}
	h.Incoming = &x.Child
	log.Printf("supervisor takeover: checking %s (%d instances) with leader using %s; no further takeover", service, 1+len(x.Child.Peers), version)
	if fallback {
		h.InstalledPath = exe
	}
	return servePart(ctx, fresh, version, "supervisor", nil, h, nil, ln)
}

func guardedHandoff(ctx context.Context, config, version, service, inherit string, c *Config, sock *os.File, ln net.Listener) error {
	return runHandoff(ctx, config, version, service, inherit, &handoffGuard{
		config:   c,
		listener: ln,
		arm:      func(x *handoffState, outputs []int) error { return sendFallback(sock, x, outputs) },
		floor:    func(index uint64) error { return sendFloor(sock, index) },
		discard:  func() error { return sendFloor(sock, 0) },
	})
}

func sameRescueClient(path string, pid int) bool {
	client, err := os.Stat("/proc/" + strconv.Itoa(pid) + "/exe")
	if err != nil {
		return false
	}
	installed, err := os.Stat(path)
	return err == nil && os.SameFile(client, installed)
}

func subreaper(enabled uintptr) error {
	const prSetChildSubreaper = 36
	if _, _, errno := syscall.Syscall6(syscall.SYS_PRCTL, prSetChildSubreaper, enabled, 0, 0, 0, 0); errno != 0 {
		return errno
	}
	return nil
}

// While guarding we have exactly one exec.Cmd. Never wait(-1): that could
// steal its status. After takeover normal Go waiters own every fresh launch.
func reapOrphans(final bool, except ...int) error {
	// Some kernels omit /proc/self/task/*/children. Only the kernel's
	// wait result establishes parenthood, not a PID or PPid from procfs.
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 1 || slices.Contains(except, pid) {
			continue
		}
		for {
			n, err := syscall.Wait4(pid, nil, syscall.WNOHANG, nil)
			if err == syscall.EINTR {
				continue
			}
			if err == syscall.ECHILD {
				break
			}
			if err != nil {
				return err
			}
			if n == 0 && final {
				return errors.New("unexpected surviving child")
			}
			break
		}
	}
	return nil
}

func guardSupervisor(ctx context.Context, cmd *exec.Cmd, sock *os.File, fallback bool) (*rescueRecord, error) {
	if err := subreaper(1); err != nil {
		return nil, err
	}
	defer subreaper(0)
	if err := reapOrphans(true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	events := make(chan os.Signal, 1)
	signal.Notify(events, syscall.SIGCHLD)
	defer signal.Stop(events)
	var requests chan os.Signal
	if fallback {
		requests = make(chan os.Signal, 1)
		signal.Notify(requests, syscall.SIGUSR2)
		defer signal.Stop(requests)
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	cmd.ExtraFiles[0].Close()
	stopped := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		cancel := ctx.Done()
		for {
			select {
			case <-cancel:
				cmd.Process.Signal(syscall.SIGTERM)
				cancel = nil
			case <-requests:
				if ctx.Err() == nil {
					cmd.Process.Signal(syscall.SIGUSR2)
				}
			case <-events:
				if err := reapOrphans(false, cmd.Process.Pid); err != nil {
					log.Printf("rescue: reap: %v", err)
				}
			case <-stopped:
				return
			}
		}
	}()
	var last *rescueRecord
	var floor uint64
	var readErr error
	for {
		r, err := receiveCheckpoint(sock, fallback)
		if err == io.EOF {
			break
		}
		if err != nil {
			readErr = err
			cmd.Process.Signal(syscall.SIGTERM)
			break
		}
		if r.discard {
			last.close()
			last = nil
			continue
		}
		if r.floor != 0 {
			floor = max(floor, r.floor)
			continue
		}
		if fallback {
			log.Printf("supervisor fallback: armed for %s (%d instances)", r.state.Service, 1+len(r.state.Child.Peers))
		} else if last == nil || last.state.Child.PID != r.state.Child.PID {
			log.Printf("rescue: checkpoint for %s pid %d", r.state.Service, r.state.Child.PID)
		}
		floor = max(floor, r.state.Child.Index)
		last.close()
		last = r
	}
	// Closing the channel can precede reparenting. Wait for exactly the
	// supervisor before checking the pidfd, then stop all orphan collection.
	err := cmd.Wait()
	close(stopped)
	<-done
	if readErr != nil {
		last.close()
		return nil, readErr
	}
	// Rescue requires a fatal signal. Guarded exec can also fail with a
	// startup error, but never recover after a clean exit or a unit stop.
	if ctx.Err() != nil || err == nil || cmd.ProcessState == nil || (!fallback && !cmd.ProcessState.Sys().(syscall.WaitStatus).Signaled()) {
		last.close()
		return nil, err
	}
	if last == nil || floor == 0 {
		last.close()
		return nil, fmt.Errorf("no rescue checkpoint: %w", err)
	}
	if err := subreaper(0); err != nil {
		last.close()
		return nil, err
	}
	pids := []int{last.state.Child.PID}
	for _, peer := range last.state.Child.Peers {
		pids = append(pids, peer.PID)
	}
	if err := reapOrphans(true, pids...); err != nil {
		last.close()
		return nil, err
	}
	last.state.Child.Index = floor
	for i := range last.state.Child.Peers {
		last.state.Child.Peers[i].Index = floor
	}
	return last, nil
}
