//go:build unix

package node

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// execRuntime runs a process in its own process group, as the run's user
// when it names one, and on Linux in a cgroup of its own inside the
// instance's. There's no chroot: it sees the node's filesystem and
// network, and volumes are links in the instance directory.
type execRuntime struct{}

func (execRuntime) Name() string                               { return spec.RuntimeExec }
func (execRuntime) Inside(dir string) (string, bool)           { return dir, true }
func (execRuntime) Pull(context.Context, string) (bool, error) { return false, nil }

func (execRuntime) Cleanup(id, dir string) {
	pidFile := filepath.Join(dir, "."+id+".pid")
	b, err := os.ReadFile(pidFile)
	if err != nil {
		return
	}
	os.Remove(pidFile)
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || pid <= 1 || goruntime.GOOS != "linux" {
		return
	}
	// Only a process that is still ours: a reused PID is left alone.
	environ, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	if err != nil || !bytes.Contains(environ, []byte("NOTHING_ID="+id+"\x00")) {
		return
	}
	syscall.Kill(-pid, syscall.SIGKILL)
	for range 50 {
		if syscall.Kill(pid, 0) != nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (execRuntime) Start(l *launch) (*handle, error) {
	if len(l.Args) == 0 {
		return nil, fmt.Errorf("nothing to run")
	}
	for _, m := range l.Mounts {
		if m.Path == l.Dir {
			continue
		}
		// Volumes show up inside the instance directory.
		link, err := inside(l.Dir, strings.TrimPrefix(m.Path, "/"))
		if err != nil {
			return nil, err
		}
		if err := noLinks(l.Dir, link); err != nil {
			return nil, err
		}
		os.MkdirAll(filepath.Dir(link), 0o755)
		os.Remove(link)
		if err := os.Symlink(m.Host, link); err != nil {
			return nil, err
		}
	}
	command := l.Args[0]
	if !filepath.IsAbs(command) && strings.Contains(command, "/") {
		command = filepath.Join(l.Dir, command)
	}
	dir := l.Dir
	if l.Workdir != "" {
		dir = l.Workdir
		if !filepath.IsAbs(l.Workdir) {
			dir = filepath.Join(l.Dir, l.Workdir)
		}
	}
	env := map[string]string{"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"}
	for k, v := range l.Env {
		env[k] = v
	}
	env["NOTHING_ID"] = l.ID
	var cred *syscall.Credential
	if l.User != "" {
		u, err := user.Lookup(l.User)
		if err != nil {
			return nil, err
		}
		uid, uidErr := strconv.ParseUint(u.Uid, 10, 32)
		gid, gidErr := strconv.ParseUint(u.Gid, 10, 32)
		if l.transfer && (uidErr != nil || gidErr != nil || uid == 0 || gid == 0) {
			return nil, fmt.Errorf("supervisor handoff needs an unprivileged user and group")
		}
		if uint64(os.Getuid()) != uid {
			cred = &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}
			if l.transfer {
				// No rendered or fetched files. Never walk a writable tree
				// on restart: the run could have renamed its log directory.
				if err := os.Chown(l.Dir, int(uid), int(gid)); err != nil {
					return nil, err
				}
			} else {
				chownTree(l.Dir, int(uid), int(gid))
				chownWorkspace(l, int(uid), int(gid))
			}
		}
		env["HOME"], env["USER"] = u.HomeDir, u.Username
	}
	if l.transfer && cred == nil {
		return nil, fmt.Errorf("supervisor handoff needs a separate user")
	}
	commandFor := func() *exec.Cmd {
		cmd := exec.Command(command, l.Args[1:]...)
		cmd.Dir, cmd.Env = dir, envList(env)
		cmd.Stdout, cmd.Stderr = l.Stdout, l.Stderr
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Credential: cred}
		return cmd
	}
	cg := l.Cgroup
	var leaf *os.File
	if cg != nil {
		f, err := cg.leaf(l.ID)
		if err != nil {
			return nil, fmt.Errorf("cgroup: %w", err)
		}
		leaf = f
		defer leaf.Close()
	}
	if l.transfer {
		cmd := commandFor()
		if leaf == nil || !intoCgroup(cmd.SysProcAttr, leaf) {
			if leaf != nil {
				cg.remove(l.ID)
			}
			return nil, fmt.Errorf("supervisor handoff needs direct cgroup placement")
		}
		h, err := startChild(cmd, l)
		if err != nil {
			cg.remove(l.ID)
			return nil, fmt.Errorf("handoff: start in cgroup: %w", err)
		}
		return h, nil
	}
	pidFile := filepath.Join(l.Dir, "."+l.ID+".pid")
	signal := func(cmd *exec.Cmd, sig syscall.Signal) error { return syscall.Kill(-cmd.Process.Pid, sig) }
	kill := func(cmd *exec.Cmd) {
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if cg != nil {
			cg.kill(l.ID) // what left the group too
		}
	}
	var cmd *exec.Cmd
	after := func() {
		// Whatever the run left in its group, or its cgroup, goes with it.
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if cg != nil {
			cg.remove(l.ID)
		}
		os.Remove(pidFile)
	}
	cmd = commandFor()
	inside := leaf != nil && intoCgroup(cmd.SysProcAttr, leaf)
	h, err := startCmd(cmd, signal, kill, after)
	if err != nil && inside {
		// A kernel before 5.7 can't start it in the cgroup: it goes in
		// once started.
		cmd, inside = commandFor(), false
		h, err = startCmd(cmd, signal, kill, after)
	}
	if err != nil {
		if cg != nil {
			cg.remove(l.ID)
		}
		return nil, err
	}
	if leaf != nil && !inside {
		cg.add(l.ID, cmd.Process.Pid)
	}
	writeFresh(pidFile, []byte(strconv.Itoa(cmd.Process.Pid)), 0o600)
	return h, nil
}

// numericUser reads a container's user given as UID or UID:GID, the only
// form the node can own files for without the image's passwd.
// nofile is the open-files limit a container gets: this process's own (the
// shim's, from the containerd service), up to the kernel's usual 1<<20,
// which is Docker's too.
func nofile() uint64 {
	var r syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &r); err != nil || r.Max < 1024 {
		return 1024
	}
	return min(uint64(r.Max), 1<<20)
}

func numericUser(s string) (uid, gid int, ok bool) {
	u, g, both := strings.Cut(s, ":")
	uid, err := strconv.Atoi(u)
	if err != nil || uid < 0 {
		return 0, 0, false
	}
	gid = uid
	if both {
		if gid, err = strconv.Atoi(g); err != nil || gid < 0 {
			return 0, 0, false
		}
	}
	return uid, gid, true
}

// ownerOf is who owns path.
func ownerOf(path string) (uid, gid int, ok bool) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, 0, false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, false
	}
	return int(st.Uid), int(st.Gid), true
}

func chownWorkspace(l *launch, uid, gid int) {
	if l.Workspace != "" {
		chownTree(l.Workspace, uid, gid)
	}
}

func chownTree(root string, uid, gid int) {
	filepath.Walk(root, func(p string, _ os.FileInfo, err error) error {
		if b := filepath.Base(p); err == nil && (!strings.HasPrefix(b, ".") || b == outputFile) {
			os.Lchown(p, uid, gid)
		}
		return nil
	})
}
