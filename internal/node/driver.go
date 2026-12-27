package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// launch is one run of an instance, ready to start.
type launch struct {
	ID    string   // nothing-<instance>-<run>: the container name, and a tag for processes
	Args  []string // exec, split and expanded, then args
	Image string
	// Exec says Args start with the run's own command, which replaces the
	// image's entrypoint and command. Without it, Args go to the image's
	// entrypoint in place of its command, as with docker run.
	Exec     bool
	isolated bool // private network, no host mounts
	Env      map[string]string
	Dir      string // the instance directory on the node
	// Workspace is the directory a workflow run's jobs share, when it
	// has one: it goes to the run's user as Dir does.
	Workspace string
	Workdir   string // as the run sees it; empty for the default
	User      string
	Mounts    []mount
	Ports     []portMap
	Stdout    io.Writer
	Stderr    io.Writer
	// Cgroup is the instance's, with its limits, on a node with cgroups:
	// exec and containerd runs each get one in it, named ID.
	Cgroup *cgroup
	// CPU and Memory are the instance's caps, in millicores and MiB, 0
	// for none, for a runtime that takes them itself (Apple's container).
	CPU, Memory    int
	transfer       bool // retain the log pipe for planned supervisor re-exec
	handoff        *Handoff
	attached       *attachedContainer
	secretVersions map[string]uint64 // immutable after expansion, not part of the restart signature
}

type mount struct {
	Host, Path string
	ReadOnly   bool
}

type portMap struct{ Host, To int }

// runtime starts runs one way. Every runtime keeps a child process per
// run (the process itself, or the CLI attached to the container), so
// exits, exit codes and logs work the same.
type Runtime interface {
	Name() string
	// Inside is where a run sees the instance directory, and whether it
	// shares the node's network (so it listens on the host port).
	Inside(dir string) (string, bool)
	// Pull gets image unless it's there already: true when it pulled it,
	// which makes it the agent's to remove again (gc).
	Pull(ctx context.Context, image string) (bool, error)
	// Cleanup removes what an earlier agent may have left under id.
	Cleanup(id, dir string)
	Start(l *launch) (*handle, error)
}

type handle struct {
	output   *childOutput
	attached *attachedContainer
	cmd      *exec.Cmd
	exited   chan struct{}
	code     int
	signal   func(syscall.Signal) error
	kill     func()
}

// outputWait is how long a run's output is read for after it has exited,
// when something it started still holds the pipe.
var outputWait = 5 * time.Second

// startCmd starts cmd and waits for it in the background; after runs once
// it has exited.
func startCmd(cmd *exec.Cmd, signal func(*exec.Cmd, syscall.Signal) error, kill func(*exec.Cmd), after func()) (*handle, error) {
	// A run has ended when its process has. Without this, Wait reads the
	// output until every process holding it is gone: a job that left one
	// in the background would never end, and after never get to kill it.
	cmd.WaitDelay = outputWait
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	h := &handle{cmd: cmd, exited: make(chan struct{})}
	h.signal = func(sig syscall.Signal) error { return signal(cmd, sig) }
	h.kill = func() { kill(cmd) }
	go func() {
		err := cmd.Wait()
		var ee *exec.ExitError
		switch {
		case errors.As(err, &ee):
			h.code = ee.ExitCode()
		case errors.Is(err, exec.ErrWaitDelay):
			h.code = cmd.ProcessState.ExitCode() // it exited; its output was cut
		case err != nil:
			h.code = -1
		}
		if after != nil {
			after()
		}
		close(h.exited)
	}()
	return h, nil
}

// stop sends sig, waits up to timeout, then kills, and returns once the
// run has ended: true when it took the kill.
func (h *handle) stop(sig syscall.Signal, timeout time.Duration) bool {
	h.signal(sig)
	select {
	case <-h.exited:
		return false
	case <-time.After(timeout):
	}
	h.kill()
	select {
	case <-h.exited:
	case <-time.After(30 * time.Second):
		h.cmd.Process.Kill()
		<-h.exited
	}
	return true
}

var signals = map[string]syscall.Signal{
	"SIGHUP": syscall.SIGHUP, "SIGINT": syscall.SIGINT, "SIGQUIT": syscall.SIGQUIT,
	"SIGKILL": syscall.SIGKILL, "SIGTERM": syscall.SIGTERM, "SIGUSR1": syscall.SIGUSR1,
	"SIGUSR2": syscall.SIGUSR2,
}

func parseSignal(s string) syscall.Signal {
	if sig, ok := signals[strings.ToUpper(s)]; ok {
		return sig
	}
	return syscall.SIGTERM
}

func sigName(sig syscall.Signal) string {
	for k, v := range signals {
		if v == sig {
			return k
		}
	}
	return "SIGTERM"
}

func envList(env map[string]string) []string {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+env[k])
	}
	return out
}

// envFile writes the environment where only the agent can read it, so
// values don't show on a command line in ps. Values with newlines can't
// go in a file; they come back to be passed as flags.
func envFile(path string, env map[string]string) (multiline []string, err error) {
	var b bytes.Buffer
	for _, kv := range envList(env) {
		if strings.ContainsAny(kv, "\n\r") {
			multiline = append(multiline, kv)
			continue
		}
		b.WriteString(kv)
		b.WriteByte('\n')
	}
	return multiline, writeFresh(path, b.Bytes(), 0o600)
}

func run(ctx context.Context, name string, args ...string) (string, error) {
	var out, errb bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s %s: %v: %s", filepath.Base(name), strings.Join(args[:min(len(args), 3)], " "), err, strings.TrimSpace(errb.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

func quick(name string, args ...string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	run(ctx, name, args...)
}

// NormalizeImage gives an image its registry and tag the way containerd
// wants them: nginx is docker.io/library/nginx:latest.
func NormalizeImage(ref string) string {
	name, digest, hasDigest := strings.Cut(ref, "@")
	first, _, hasSlash := strings.Cut(name, "/")
	if !hasSlash {
		name = "docker.io/library/" + name
	} else if !strings.ContainsAny(first, ".:") && first != "localhost" {
		name = "docker.io/" + name
	}
	if i := strings.LastIndexByte(name, ':'); i < strings.LastIndexByte(name, '/') && !hasDigest {
		name += ":latest"
	}
	if hasDigest {
		return name + "@" + digest
	}
	return name
}

// Ordinary containerd runs share the host network and mount /nothing.
// Isolated runs get neither, including no host resolver files.
type containerd struct {
	ctr, namespace string
	runc           string // RuncLink's, when there is one
}

func (containerd) Name() string                 { return spec.RuntimeContainerd }
func (containerd) Inside(string) (string, bool) { return "/nothing", true }
func (c containerd) ctl(ctx context.Context, args ...string) (string, error) {
	return run(ctx, c.ctr, append([]string{"-n", c.namespace}, args...)...)
}

func (c containerd) Pull(ctx context.Context, image string) (bool, error) {
	image = NormalizeImage(image)
	if out, err := c.ctl(ctx, "images", "ls", "-q", "name=="+image); err == nil && out != "" {
		return false, nil // there already, from a pull or zgap
	}
	_, err := c.ctl(ctx, "images", "pull", image)
	return err == nil, err
}

// RemoveImage removes image and, with --sync, the content and snapshots
// only it held. One that's gone already is removed. The CRI plugin keeps
// a sha256:<id> ref beside every image it sees in its namespace, and
// outlives the name: those go too when no other name has the image.
func (c containerd) RemoveImage(ctx context.Context, image string) error {
	refs := []string{image}
	if out, err := c.ctl(ctx, "images", "ls"); err == nil {
		refs = append(refs, criIDs(out, image)...)
	}
	_, err := c.ctl(ctx, append([]string{"images", "rm", "--sync"}, refs...)...)
	if err != nil {
		if out, lerr := c.ctl(ctx, "images", "ls", "-q", "name=="+image); lerr == nil && out == "" {
			return nil
		}
	}
	return err
}

// criIDs reads ctr images ls (REF TYPE DIGEST ...) for the sha256: refs
// with image's digest, none when another name has it too.
func criIDs(ls, image string) []string {
	byDigest := map[string][]string{}
	digest := ""
	for line := range strings.SplitSeq(ls, "\n") {
		f := strings.Fields(line)
		if len(f) < 3 || f[0] == "REF" {
			continue
		}
		byDigest[f[2]] = append(byDigest[f[2]], f[0])
		if f[0] == image {
			digest = f[2]
		}
	}
	var ids []string
	for _, ref := range byDigest[digest] {
		switch {
		case ref == image:
		case strings.HasPrefix(ref, "sha256:"):
			ids = append(ids, ref)
		default:
			return nil
		}
	}
	return ids
}

func (c containerd) Cleanup(id, _ string) {
	quick(c.ctr, "-n", c.namespace, "tasks", "kill", "-s", "SIGKILL", id)
	quick(c.ctr, "-n", c.namespace, "tasks", "rm", "-f", id)
	quick(c.ctr, "-n", c.namespace, "containers", "rm", id)
}

// hostNameFiles are bound read-only into a normal containerd run, which shares
// the node's network but would otherwise resolve names by the image's own
// files, or not at all. A systemd-resolved stub in resolv.conf works as
// is, the cluster's zone included when the host routes it there.
var hostNameFiles = []string{"/etc/resolv.conf", "/etc/hosts"}

func (c containerd) Start(l *launch) (*handle, error) {
	if l.isolated && (l.Cgroup == nil || len(l.Mounts) != 0 || l.transfer || l.User != "65532:65532") {
		return nil, errors.New("invalid tenant container launch")
	}
	multi, err := envFile(filepath.Join(l.Dir, "."+l.ID+".env"), l.Env)
	if err != nil {
		return nil, err
	}
	// A normal container run as a numeric user gets the instance directory, as an
	// exec run as a named one does, so it can read its secrets.
	id := l.ID
	if l.transfer {
		if err := c.prepareAttached(l); err != nil {
			return nil, err
		}
		id = l.attached.id
	} else if uid, gid, ok := numericUser(l.User); !l.isolated && ok && uid != os.Getuid() {
		chownTree(l.Dir, uid, gid)
		chownWorkspace(l, uid, gid)
	}
	args := []string{"-n", c.namespace, "run", "--rm"}
	hostFiles := hostNameFiles
	if l.isolated {
		if len(multi) > 0 {
			return nil, errors.New("multiline tenant environment would expose values in ctr arguments")
		}
		hostFiles = nil
	} else {
		args = append(args, "--net-host")
	}
	args = append(args, "--env-file", filepath.Join(l.Dir, "."+l.ID+".env"), "--label", "nothing.id="+l.ID)
	if c.runc != "" {
		args = append(args, "--runc-binary", c.runc)
	}
	for _, kv := range multi {
		args = append(args, "--env", kv)
	}
	for _, f := range hostFiles {
		if _, err := os.Stat(f); err == nil {
			args = append(args, "--mount", "type=bind,src="+f+",dst="+f+",options=rbind:ro")
		}
	}
	for _, m := range l.Mounts {
		opt := "rbind:rw"
		if m.ReadOnly {
			opt = "rbind:ro"
		}
		args = append(args, "--mount", "type=bind,src="+m.Host+",dst="+m.Path+",options="+opt)
	}
	if l.Workdir != "" {
		args = append(args, "--cwd", l.Workdir)
	}
	if l.User != "" {
		args = append(args, "--user", l.User)
	}
	if l.Cgroup != nil {
		// runc makes it, under the instance's, and removes it with the
		// container.
		args = append(args, "--cgroup", l.Cgroup.path(l.ID))
	}
	image := NormalizeImage(l.Image)
	args = append(args, image, id)
	if !l.Exec && len(l.Args) > 0 {
		// ctr runs whatever follows the image as the whole process.
		entry, err := c.entrypoint(image)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", image, err)
		}
		args = append(args, entry...)
	}
	args = append(args, l.Args...)
	cmd := exec.Command(c.ctr, args...)
	cmd.Stdout, cmd.Stderr = l.Stdout, l.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if l.transfer {
		if l.handoff == nil {
			return nil, errors.New("missing container ownership tracker")
		}
		l.handoff.owned.Store(l.attached.id, true)
		h, err := startChild(cmd, l)
		if err != nil {
			l.handoff.owned.Delete(l.attached.id)
		}
		return h, err
	}
	signal := func(cmd *exec.Cmd, sig syscall.Signal) error {
		_, err := run(context.Background(), c.ctr, "-n", c.namespace, "tasks", "kill", "-s", sigName(sig), l.ID)
		return err
	}
	kill := func(cmd *exec.Cmd) { signal(cmd, syscall.SIGKILL) }
	return startCmd(cmd, signal, kill, func() { c.Cleanup(l.ID, l.Dir) })
}

// appleContainer runs images in Apple's container (a small VM each) on
// macOS. It has its own address, so ports are published from the node's.
//
// Its services run per user, in that user's launchd session. An agent run
// as root (a launchd daemon) reaches them through as: each CLI call goes
// through launchctl asuser and sudo, and instance directories are given
// to that user, whose services read them.
// appleMinMemory is the least memory, in MiB, Apple's CLI gives a VM.
const appleMinMemory = 200

type appleContainer struct {
	cli string
	as  *owner
}

// owner is the user an agent run as root hands Apple's container to.
type owner struct {
	uid, gid int
	name     string
	wrap     []string // what runs the CLI as them; asUser's when nil
}

func (o *owner) prefix() []string {
	if o.wrap != nil {
		return o.wrap
	}
	return []string{"/bin/launchctl", "asuser", strconv.Itoa(o.uid), "/usr/bin/sudo", "-n", "-H", "-u", o.name, "--"}
}

func (appleContainer) Name() string                 { return spec.RuntimeContainer }
func (appleContainer) Inside(string) (string, bool) { return "/nothing", false }

// cmd is the command line that runs the CLI with args.
func (a appleContainer) cmd(args ...string) (string, []string) {
	if a.as == nil {
		return a.cli, args
	}
	p := a.as.prefix()
	return p[0], append(append(slices.Clone(p[1:]), a.cli), args...)
}

func (a appleContainer) run(ctx context.Context, args ...string) (string, error) {
	name, argv := a.cmd(args...)
	return run(ctx, name, argv...)
}

// Probe says whether the container services answer.
func (a appleContainer) Probe(ctx context.Context) error {
	_, err := a.run(ctx, "system", "status")
	return err
}

func (a appleContainer) Pull(ctx context.Context, image string) (bool, error) {
	if _, err := a.run(ctx, "image", "inspect", image); err == nil {
		return false, nil
	}
	_, err := a.run(ctx, "image", "pull", image)
	return err == nil, err
}

func (a appleContainer) RemoveImage(ctx context.Context, image string) error {
	_, err := a.run(ctx, "image", "delete", image)
	if err != nil {
		if _, ierr := a.run(ctx, "image", "inspect", image); ierr != nil {
			return nil // gone already
		}
	}
	return err
}

func (a appleContainer) Cleanup(id, _ string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a.run(ctx, "delete", "-f", id)
}

func (a appleContainer) Start(l *launch) (*handle, error) {
	path := filepath.Join(l.Dir, "."+l.ID+".env")
	multi, err := envFile(path, l.Env)
	if err != nil {
		return nil, err
	}
	if a.as != nil {
		// The user's services mount the directory and the CLI reads the
		// env file, both as them.
		chownTree(l.Dir, a.as.uid, a.as.gid)
		chownWorkspace(l, a.as.uid, a.as.gid)
		os.Lchown(path, a.as.uid, a.as.gid)
	}
	args := []string{"run", "--rm", "--name", l.ID, "--env-file", path, "-l", "nothing.id=" + l.ID}
	for _, kv := range multi {
		args = append(args, "-e", kv)
	}
	for _, m := range l.Mounts {
		v := m.Host + ":" + m.Path
		if m.ReadOnly {
			v += ":ro"
		}
		args = append(args, "-v", v)
	}
	for _, p := range l.Ports {
		args = append(args, "-p", strconv.Itoa(p.Host)+":"+strconv.Itoa(p.To))
	}
	if l.Workdir != "" {
		args = append(args, "-w", l.Workdir)
	}
	if l.User != "" {
		args = append(args, "-u", l.User)
	}
	// Its VM is the cap: as many CPUs as the limit, rounded up, and the
	// memory, its own kernel's included, which the CLI takes from 200 MiB.
	// Without them it gets the CLI's defaults.
	if l.CPU > 0 {
		args = append(args, "--cpus", strconv.Itoa((l.CPU+999)/1000))
	}
	if l.Memory > 0 {
		args = append(args, "--memory", strconv.Itoa(max(l.Memory, appleMinMemory))+"M")
	}
	rest := l.Args
	if l.Exec && len(rest) > 0 {
		// The run's own command replaces the image's entrypoint too.
		args = append(args, "--entrypoint", rest[0])
		rest = rest[1:]
	}
	args = append(args, l.Image)
	args = append(args, rest...)
	name, argv := a.cmd(args...)
	cmd := exec.Command(name, argv...)
	cmd.Stdout, cmd.Stderr = l.Stdout, l.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	signal := func(cmd *exec.Cmd, sig syscall.Signal) error {
		_, err := a.run(context.Background(), "kill", "-s", sigName(sig), l.ID)
		return err
	}
	kill := func(cmd *exec.Cmd) { a.Cleanup(l.ID, l.Dir) }
	return startCmd(cmd, signal, kill, func() { a.Cleanup(l.ID, l.Dir) })
}

// entrypoint reads the image's entrypoint from containerd's content
// store: the image's index or manifest, this machine's manifest, then its
// config.
func (c containerd) entrypoint(image string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out, err := c.ctl(ctx, "images", "ls", "name=="+image)
	if err != nil {
		return nil, err
	}
	// REF TYPE DIGEST SIZE PLATFORMS LABELS, after a header.
	var digest string
	for _, line := range strings.Split(out, "\n") {
		if f := strings.Fields(line); len(f) >= 3 && f[0] == image {
			digest = f[2]
		}
	}
	if digest == "" {
		return nil, errors.New("not in containerd's images")
	}
	var doc struct {
		Manifests []struct {
			Digest   string `json:"digest"`
			Platform struct {
				OS           string `json:"os"`
				Architecture string `json:"architecture"`
			} `json:"platform"`
		} `json:"manifests"`
		Config struct {
			Digest string `json:"digest"`
		} `json:"config"`
	}
	get := func(d string, v any) error {
		b, err := c.ctl(ctx, "content", "get", d)
		if err != nil {
			return err
		}
		return json.Unmarshal([]byte(b), v)
	}
	if err := get(digest, &doc); err != nil {
		return nil, err
	}
	if len(doc.Manifests) > 0 { // an index: this machine's manifest
		digest = ""
		for _, m := range doc.Manifests {
			if m.Platform.OS == "linux" && m.Platform.Architecture == runtime.GOARCH {
				digest = m.Digest
				break
			}
		}
		if digest == "" {
			return nil, fmt.Errorf("no linux/%s manifest", runtime.GOARCH)
		}
		if err := get(digest, &doc); err != nil {
			return nil, err
		}
	}
	if doc.Config.Digest == "" {
		return nil, errors.New("no image config")
	}
	var config struct {
		Config struct {
			Entrypoint []string `json:"Entrypoint"`
		} `json:"config"`
	}
	if err := get(doc.Config.Digest, &config); err != nil {
		return nil, err
	}
	return config.Config.Entrypoint, nil
}

// Prober is a runtime that can say whether it answers yet.
type Prober interface {
	Probe(ctx context.Context) error
}

// Detect finds the runtimes this node has: exec always, containerd when
// ctr is on the PATH and answers, container on macOS when it's there.
func Detect(ctx context.Context, namespace string) []Runtime {
	rts := []Runtime{execRuntime{}}
	if p, err := exec.LookPath("ctr"); err == nil {
		c := containerd{ctr: p, namespace: namespace}
		if _, err := c.ctl(ctx, "version"); err == nil {
			rts = append(rts, c)
		}
	}
	if p, err := exec.LookPath("container"); err == nil {
		if _, err := run(ctx, p, "system", "status"); err == nil {
			rts = append(rts, appleContainer{cli: p})
		}
	}
	return rts
}
