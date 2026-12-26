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

// A cold start owns nothing. A fresh launch may share the namespace only
// with attached clients already tracked by this supervisor.
func (c containerd) requireEmpty(ctx context.Context) error {
	_, err := c.inventory(ctx, func(string) bool { return false })
	return err
}

func (c containerd) inventory(ctx context.Context, allowed func(string) bool) (map[string]int, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	bad := errors.New("containerd handoff needs a confirmed empty namespace except for owned running tasks")
	ids, err := c.ctl(ctx, "containers", "ls", "-q")
	if err != nil {
		return nil, bad
	}
	tasks := map[string]int{}
	for _, id := range strings.Fields(ids) {
		if _, ok := tasks[id]; ok || !allowed(id) {
			return nil, bad
		}
		tasks[id] = 0
	}
	text, err := c.ctl(ctx, "tasks", "ls")
	lines := strings.Split(text, "\n")
	if err != nil || ctx.Err() != nil || !emptyTaskList.MatchString(lines[0]) || len(lines) != len(tasks)+1 {
		return nil, bad
	}
	for _, line := range lines[1:] {
		f := strings.Fields(line)
		if len(f) != 3 || f[2] != "RUNNING" {
			return nil, bad
		}
		pid, err := strconv.Atoi(f[1])
		prev, ok := tasks[f[0]]
		if !ok || prev != 0 || err != nil || pid <= 1 {
			return nil, bad
		}
		tasks[f[0]] = pid
	}
	return tasks, nil
}

func (a *Agent) attachedTasks(ctx context.Context) (map[string]int, error) {
	for _, rt := range a.runtimes() {
		if c, ok := rt.(containerd); ok {
			return c.inventory(ctx, func(string) bool { return true })
		}
	}
	return nil, nil
}

func checkContainers(tasks map[string]int, children []Transfer) error {
	seen := map[string]bool{}
	for _, x := range children {
		if id := x.Container.ID; id != "" {
			if seen[id] || x.Container.PID <= 1 || tasks[id] != x.Container.PID {
				return errors.New("unexpected attached task")
			}
			seen[id] = true
		}
	}
	if len(tasks) != len(seen) {
		return errors.New("unexpected extra container")
	}
	return nil
}

func (c containerd) prepareAttached(l *launch) error {
	if l.Cgroup == nil {
		return errors.New("containerd handoff requires a cgroup")
	}
	if _, err := c.inventory(context.Background(), func(id string) bool {
		if l.handoff == nil {
			return false
		}
		_, ok := l.handoff.owned.Load(id)
		return ok
	}); err != nil {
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

func (a *Agent) inspectChild(ctx context.Context, in *spec.Instance, child int, ac *attachedContainer, tasks map[string]int) (containerIdentity, int, error) {
	var x containerIdentity
	r := &in.Spec.Template.Run
	if r.RuntimeOf() == spec.RuntimeExec && ac == nil {
		return x, child, nil
	}
	bad := errors.New("cannot confirm attached containerd task")
	if ac == nil || r.RuntimeOf() != spec.RuntimeContainerd {
		return x, 0, bad
	}
	c := ac.runtime
	info, err := c.ctl(ctx, "containers", "info", ac.id)
	var meta struct {
		ID, Image string
		Labels    map[string]string
	}
	if err != nil || json.Unmarshal([]byte(info), &meta) != nil || meta.ID != ac.id || meta.Image != NormalizeImage(r.Image) || meta.Labels["nothing.id"] != "nothing-"+in.Name+"-main" {
		return x, 0, bad
	}
	pid := tasks[ac.id]
	if pid <= 1 || pid == child {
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
