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
	"strconv"
	"syscall"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/privatefs"
	"github.com/zoctl/nothing/internal/spec"
)

// RunRescue keeps the main process alive as the nearest subreaper. The
// supervisor can die once; neither a disk record nor a PID authorizes rescue.
func RunRescue(ctx context.Context, config, version, service string, child bool) error {
	if child {
		for fd := 3; fd <= 5; fd++ {
			syscall.CloseOnExec(fd)
		}
	}
	if os.Geteuid() != 0 || version == "" || !filepath.IsAbs(config) || os.Getenv("NOTHING_UPGRADE_IDLE") != "" || os.Getenv("NOTHING_SUPERVISOR_SOCKETS") != "" || os.Getenv("LISTEN_PID") != "" || os.Getenv("LISTEN_FDS") != "" {
		return errors.New("rescue requires root, absolute config path, no idle upgrades or socket activation")
	}
	load := func() (*Config, [32]byte, error) {
		c, err := Load(config)
		if err != nil || len(c.Runtimes) != 1 {
			return nil, [32]byte{}, errors.New("rescue requires a valid single-runtime agent config")
		}
		id, err := handoffConfig(c, nil)
		return c, id, err
	}
	c, id, err := load()
	if err != nil {
		return err
	}
	self := runningBinary()
	current := func() bool {
		path, err := os.Executable()
		if err != nil || self == nil {
			return false
		}
		fi, err := os.Stat(path)
		return err == nil && os.SameFile(fi, self) && liveControl(path, controlVersion)
	}
	if !current() {
		return errors.New("rescue needs control running the installed supervisor binary")
	}
	h := &node.Handoff{Service: service, Rescue: true}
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
		var expected [33]byte
		if n, err := sock.Read(expected[:]); err != nil || n != len(id) || [32]byte(expected[:32]) != id || ln.Addr().Network() != "unix" || ln.Addr().String() != supervisorSocket {
			return errors.New("rescue configuration or listener changed")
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
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.ExtraFiles = []*os.File{peer, file, lock}
	record, err := guardSupervisor(ctx, cmd, parent)
	if err != nil || record == nil {
		return err
	}
	defer record.close()
	fresh, now, err := load()
	x := &record.state
	if err != nil || !current() || now != id || x.Config != id || x.Parent != cmd.Process.Pid || x.Stamp != stamp || x.Service != service || ctx.Err() != nil {
		return errors.New("rescue refused: supervisor, control or config changed")
	}
	// The config binds the path, not the executable. Compare it with the
	// still-attached native client before running even a version probe.
	if fresh.Runtimes[0] == spec.RuntimeContainerd && !sameRescueClient(fresh.Containerd.Ctr, x.Child.PID) {
		return errors.New("rescue refused: attached ctr executable changed")
	}
	if _, err := record.take(); err != nil {
		return fmt.Errorf("rescue refused: %w", err)
	}
	h.Incoming = &x.Child
	log.Printf("rescue: checking %s pid %d with leader; no further takeover", service, x.Child.PID)
	return servePart(ctx, fresh, version, "supervisor", nil, h, nil, ln)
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
func reapOrphans(except int, final bool) error {
	// Some kernels omit /proc/self/task/*/children. Only the kernel's
	// wait result establishes parenthood, not a PID or PPid from procfs.
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 1 || pid == except {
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

func guardSupervisor(ctx context.Context, cmd *exec.Cmd, sock *os.File) (*rescueRecord, error) {
	if err := subreaper(1); err != nil {
		return nil, err
	}
	defer subreaper(0)
	if err := reapOrphans(0, true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	events := make(chan os.Signal, 1)
	signal.Notify(events, syscall.SIGCHLD)
	defer signal.Stop(events)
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
			case <-events:
				if err := reapOrphans(cmd.Process.Pid, false); err != nil {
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
		r, err := receiveRescue(sock)
		if err == io.EOF {
			break
		}
		if err != nil {
			readErr = err
			cmd.Process.Signal(syscall.SIGTERM)
			break
		}
		if r.floor != 0 {
			floor = max(floor, r.floor)
			continue
		}
		if last == nil || last.state.Child.PID != r.state.Child.PID {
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
	if ctx.Err() != nil || err == nil || cmd.ProcessState == nil || !cmd.ProcessState.Sys().(syscall.WaitStatus).Signaled() {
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
	if err := reapOrphans(last.state.Child.PID, true); err != nil {
		last.close()
		return nil, err
	}
	last.state.Child.Index = floor
	return last, nil
}
