package node

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// The direct child is ctr run --rm. The sole process in the cgroup is
// the task, a child of the shim. Never recover either from a name alone.
type attachedContainer struct {
	runtime containerd
	id      string
}

type containerIdentity struct {
	Namespace, ID          string
	PID                    int
	Started, ClientStarted uint64
}

func transferRun(r spec.Run) bool {
	if r.RuntimeOf() == spec.RuntimeExec {
		return r.Image == "" && r.Exec != "" && r.User != ""
	}
	uid, gid, ok := numericUser(r.User)
	if r.Runtime != spec.RuntimeContainerd || !ok || uid <= 0 || gid <= 0 || uid > 1<<31-1 || gid > 1<<31-1 || r.User != strconv.Itoa(uid)+":"+strconv.Itoa(gid) {
		return false
	}
	name, digest, _ := strings.Cut(r.Image, "@sha256:")
	if name == "" || strings.Contains(name, "@") || len(digest) != 64 {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}

const attachedPrefix = "nothing-handoff-"

var emptyTaskList = regexp.MustCompile(`^TASK[ \t]+PID[ \t]+STATUS$`)

// An empty container list alone doesn't confirm the task list is empty.
// Check both on cold startup and every fresh launch, including restarts.
func (c containerd) requireEmpty(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	bad := errors.New("containerd handoff needs a confirmed empty namespace")
	if out, err := c.ctl(ctx, "containers", "ls", "-q"); err != nil || out != "" {
		return bad
	}
	tasks, err := c.ctl(ctx, "tasks", "ls")
	if err != nil || ctx.Err() != nil || !emptyTaskList.MatchString(tasks) {
		return bad
	}
	return nil
}

func (c containerd) prepareAttached(l *launch) error {
	if l.Cgroup == nil {
		return errors.New("containerd handoff requires a cgroup")
	}
	if err := c.requireEmpty(context.Background()); err != nil {
		return err
	}
	uid, gid, _ := numericUser(l.User)
	if uid != os.Getuid() {
		if err := os.Chown(l.Dir, uid, gid); err != nil {
			return err
		}
	}
	// A delayed kill or cleanup must never target a subsequent launch.
	l.attached = &attachedContainer{runtime: c, id: attachedPrefix + strings.ToLower(rand.Text())}
	return nil
}

func (ac *attachedContainer) signal(sig syscall.Signal) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := ac.runtime.ctl(ctx, "tasks", "kill", "-s", sigName(sig), ac.id)
	return err
}

func (a *Agent) inheritedContainer(in *spec.Instance, x containerIdentity) (*attachedContainer, error) {
	if in.Spec.Template.Run.RuntimeOf() == spec.RuntimeExec && x == (containerIdentity{}) {
		return nil, nil
	}
	c, ok := a.pickRuntime(&in.Spec.Template.Run).(containerd)
	if !ok || c.namespace != x.Namespace || !strings.HasPrefix(x.ID, attachedPrefix) || spec.ValidName(x.ID, 76) != nil {
		return nil, errors.New("unexpected containerd runtime or ID")
	}
	return &attachedContainer{runtime: c, id: x.ID}, nil
}

func (a *Agent) inspectChild(ctx context.Context, in *spec.Instance, child int, ac *attachedContainer) (containerIdentity, int, error) {
	var x containerIdentity
	r := &in.Spec.Template.Run
	if r.RuntimeOf() == spec.RuntimeExec && ac == nil {
		return x, child, nil
	}
	bad := errors.New("cannot confirm sole attached containerd task")
	if ac == nil || r.RuntimeOf() != spec.RuntimeContainerd {
		return x, 0, bad
	}
	c := ac.runtime
	if ids, err := c.ctl(ctx, "containers", "ls", "-q"); err != nil || ids != ac.id {
		return x, 0, bad
	}
	info, err := c.ctl(ctx, "containers", "info", ac.id)
	var meta struct {
		ID, Image string
		Labels    map[string]string
	}
	if err != nil || json.Unmarshal([]byte(info), &meta) != nil || meta.ID != ac.id || meta.Image != NormalizeImage(r.Image) || meta.Labels["nothing.id"] != "nothing-"+in.Name+"-main" {
		return x, 0, bad
	}
	tasks, err := c.ctl(ctx, "tasks", "ls")
	fields := strings.Fields(tasks)
	if err != nil || len(fields) != 6 || strings.Join(fields[:3], " ") != "TASK PID STATUS" || fields[3] != ac.id || fields[5] != "RUNNING" {
		return x, 0, bad
	}
	pid, err := strconv.Atoi(fields[4])
	if err != nil || pid <= 1 || pid == child {
		return x, 0, bad
	}
	x = containerIdentity{Namespace: c.namespace, ID: ac.id, PID: pid, Started: a.processStart(pid), ClientStarted: a.processStart(child)}
	if x.Started == 0 || x.ClientStarted == 0 {
		return x, 0, bad
	}
	return x, pid, nil
}

func (a *Agent) processStart(pid int) uint64 {
	root := a.cfg.Handoff.proc
	if root == "" {
		root = "/proc"
	}
	b, err := os.ReadFile(filepath.Join(root, strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0
	}
	// Field 22, counting from the closing parenthesis of comm (field 2).
	s := string(b)
	end := strings.LastIndexByte(s, ')')
	if end < 0 {
		return 0
	}
	f := strings.Fields(s[end+1:])
	if len(f) < 20 || f[0] == "Z" || f[0] == "X" {
		return 0
	}
	start, err := strconv.ParseUint(f[19], 10, 64)
	if err != nil {
		return 0
	}
	return start
}
