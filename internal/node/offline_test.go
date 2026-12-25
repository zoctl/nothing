package node

import (
	"context"
	"github.com/zoctl/nothing/internal/spec"
	"os"
	"path/filepath"
	"testing"
)

func TestOfflineReconcile(t *testing.T) {
	cfg := Config{Name: "n1", DataDir: t.TempDir(), Runtimes: []Runtime{ExecRuntime()}}
	a := New(cfg)
	in := &spec.Instance{Meta: spec.Meta{Kind: spec.KindInstance, Name: "local-1", Owner: "Service/local", UID: 42}, Spec: spec.InstanceSpec{Node: "n1", Desired: spec.DesiredRun, Restart: spec.RestartAlways, Template: spec.Template{Offline: true, Run: spec.Run{Exec: "sleep 30"}}}}
	job, remote, stop, movable := *in, *in, *in, *in
	job.Owner = "Job/x"
	remote.Spec.Node = "n2"
	stop.Spec.Desired = spec.DesiredStop
	movable.Spec.Template.Offline = false
	a.saveOffline([]*spec.Instance{in, &job, &remote, &stop, &movable})
	b := New(cfg)
	list := b.loadOffline()
	if len(list) != 1 {
		t.Fatalf("cached %d assignments", len(list))
	}
	if f, err := os.Stat(filepath.Join(cfg.DataDir, "offline.json")); err != nil || f.Mode().Perm() != 0600 {
		t.Fatal("missing or exposed cache")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer func() { cancel(); b.wg.Wait() }()
	b.restoreOffline(ctx, list)
	r := b.runners[in.Name]
	if r == nil {
		t.Fatal("not restored")
	}
	waitFor(t, "offline start", func() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.status.Ready })
	b.sync(ctx, []*spec.Object{in.Object()})
	if b.runners[in.Name] != r {
		t.Fatal("replaced matching runner")
	}
	b.sync(ctx, nil)
	waitFor(t, "deleted", func() bool {
		select {
		case <-r.done:
			return true
		default:
			return false
		}
	})
	if len(New(cfg).loadOffline()) != 0 {
		t.Fatal("deleted assignment still cached")
	}
}
