package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func TestWorkspaceWorkerAccess(t *testing.T) {
	dir := t.TempDir()
	keys := dir + "/keys"
	replaceWorkerKeys(t, keys, "")
	ws := Workers{"builder": {WorkspaceOnly: true, Address: "10.0.0.21:4650", IP: "10.0.0.21", OS: "linux", Arch: "arm64", Runtimes: []string{"exec"}, CPU: 1000, Memory: 512}}
	const id = "s1:4650"
	s, err := New(Config{ID: id, Peers: []string{id}, Dir: dir, Token: tok, Scheme: "https", HTTP: http.DefaultClient, Workers: ws, WorkerKeysFile: keys, Tick: 20 * time.Millisecond, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 150 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	leader(t, map[string]*Server{id: s})
	h := s.Authenticated(s.Handler())
	results(t, call(t, s, "POST", "/v1/apply", tok, `
kind: Config
name: cfg
spec: {data: {one: allowed, two: excluded}}
---
kind: Workflow
name: build
spec:
  workspace: true
  jobs:
    get: {run: {exec: get}, env: {VALUE: "${config.cfg.one}"}}
    check: {needs: [get], run: {exec: check}}
`))
	name := started(t, call(t, s, "POST", "/v1/workflows/build/run", tok, nil)).Run
	until := func(ok func() bool) {
		t.Helper()
		for end := time.Now().Add(4 * time.Second); time.Now().Before(end); {
			if ok() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("timed out waiting for workspace")
	}
	until(func() bool { return getRun(t, s, name).Status.Phase == spec.RunRunning })
	uid := getRun(t, s, name).UID
	pin := fmt.Sprintf("%s/%d", name, uid)
	token, line, err := WorkerCredential("builder", time.Hour, pin)
	if err != nil {
		t.Fatal(err)
	}
	ordinary := strings.Replace(line, " "+pin, "", 1)
	if parseWorkerKeys([]byte(ordinary), ws) != nil || parseWorkerKeys([]byte(line), Workers{"builder": {}}) != nil || parseWorkerKeys([]byte(strings.Replace(line, pin, "wrong/0", 1)), ws) != nil {
		t.Fatal("accepted missing, unexpected or invalid Run pin")
	}
	const base = "https://example.com/v1/"
	const beat = base + "nodes/builder/heartbeat"
	const status = base + "nodes/builder/status"
	hb := node.Heartbeat{Status: spec.NodeStatus{WorkspaceRun: "spoof/7"}}
	replaceWorkerKeys(t, keys, strings.Replace(line, pin, fmt.Sprintf("%s/%d", name, uid+1), 1))
	if serve(h, "POST", beat, token, hb).Code != 403 {
		t.Fatal("accepted wrong UID")
	}
	replaceWorkerKeys(t, keys, line)
	if rec := serve(h, "POST", beat, token, hb); rec.Code != 200 {
		t.Fatalf("heartbeat: %d", rec.Code)
	}
	n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](s.store.Get(spec.KindNode, "builder"))
	if err != nil || n.Status.WorkspaceRun != pin {
		t.Fatal("wrong heartbeat pin")
	}
	watch := func(index uint64) node.Watch {
		t.Helper()
		rec := serve(h, "GET", fmt.Sprintf("%swatch?index=%d&unchanged=1&wait=1ms", base, index), token, nil)
		var out node.Watch
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &out) != nil || out.Unchanged || out.Delta || strings.Contains(rec.Body.String(), "excluded") {
			t.Fatalf("invalid projection: %d", rec.Code)
		}
		return out
	}
	until(func() bool { return len(watch(0).Objects) == 2 })
	first := watch(0).Objects[0]
	// A stale assignment with the same node and Run name must not grant a
	// Config key or a status write. Keep its Job owner so GC won't delete it.
	other, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](first)
	if err != nil || other.Spec.Template.WorkspaceKey() != pin {
		t.Fatal("wrong first assignment")
	}
	other.Name = "stale"
	other.Spec.Template.WorkspaceUID++
	other.Spec.Template.Env["VALUE"] = "${config.cfg.two}"
	other.Owner = "Job/other"
	j := &spec.Job{Meta: spec.Meta{Kind: spec.KindJob, Name: "other"}, Spec: spec.JobSpec{Template: spec.Template{Run: spec.Run{Exec: "other"}}}}
	if _, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Put(j.Object()), store.Put(other.Object())}}); err != nil {
		t.Fatal(err)
	}
	stale := s.store.Get(spec.KindInstance, other.Name)
	if stale == nil || len(watch(0).Objects) != 2 {
		t.Fatal("stale assignment visible")
	}
	update := func(o *spec.Object) node.StatusUpdate {
		return node.StatusUpdate{Name: o.Name, UID: o.UID, Status: spec.InstanceStatus{Phase: spec.PhaseSucceeded, Finished: time.Now().UTC()}}
	}
	rec := serve(h, "POST", status, token, []node.StatusUpdate{update(stale), update(first)})
	var reply struct{ Written int }
	currentStale := s.store.Get(spec.KindInstance, stale.Name)
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &reply) != nil || reply.Written != 1 || currentStale == nil || currentStale.Version != stale.Version {
		t.Fatalf("wrong status scope: HTTP %d, written %d, stale unchanged: %t", rec.Code, reply.Written, currentStale != nil && currentStale.Version == stale.Version)
	}
	until(func() bool { w := watch(0); return len(w.Objects) == 2 && w.Objects[1].Kind == spec.KindInstance })
	// Keep the completed assignment (and hence its workspace), not its sources.
	w := watch(0)
	if w.Objects[0].Kind != spec.KindInstance || w.Objects[0].UID != first.UID && w.Objects[1].UID != first.UID {
		t.Fatal("lost workspace")
	}
	next, newLine, err := WorkerCredential("builder", time.Hour, pin)
	if err != nil {
		t.Fatal(err)
	}
	replaceWorkerKeys(t, keys, newLine)
	if serve(h, "GET", base+"watch", token, nil).Code != 401 {
		t.Fatal("accepted old key")
	}
	token = next
	if len(watch(w.Index).Objects) != 2 {
		t.Fatal("missing assignments after rotation")
	}
	grant := s.activeWorkers()["builder"]
	check := s.workerGuard("builder", grant)
	v, errs := ctrl.Load(s.store)
	if len(errs) != 0 || check == nil || check() != nil {
		t.Fatal("missing workspace write guard")
	}
	s.controllerClock(v)
	s.workerGrants(v)
	v.PlacementNodes = map[string]uint64{"builder": v.Nodes["builder"].Version}
	if s.checkPlacement(v) == nil {
		t.Fatal("rotated key borrowed the old heartbeat")
	}
	if serve(h, "POST", beat, token, hb).Code != 200 {
		t.Fatal("rotated heartbeat")
	}
	s.controllerClock(v)
	s.workerGrants(v)
	if s.checkPlacement(v) != nil {
		t.Fatal("rejected current placement")
	}
	current := v.WorkerGrants["builder"]
	grant.expires = time.Now().Add(-time.Second)
	expired := current
	expired.Expires = grant.expires
	v.WorkerGrants["builder"] = expired
	if s.workerGuard("builder", grant)() == nil || s.checkPlacement(v) == nil {
		t.Fatal("accepted expired credential at append")
	}
	v.WorkerGrants["builder"] = current
	if call(t, s, "POST", "/v1/runs/"+name+"/cancel", tok, nil).Code != 200 {
		t.Fatal("cancel")
	}
	if check() == nil || s.checkPlacement(v) == nil {
		t.Fatal("accepted stale write after cancellation")
	}
	if len(watch(w.Index).Objects) != 0 || serve(h, "POST", beat, token, hb).Code != 403 || serve(h, "POST", status, token, []node.StatusUpdate{update(first)}).Code != 403 {
		t.Fatal("workspace access survived cancellation")
	}
	key := dir + "/worker.key"
	replaceWorkerKeys(t, key, newLine)
	policy, err := RetireWorkerKey(key, keys)
	if err != nil || len(policy) != 0 {
		t.Fatal("could not retire last key", err)
	}
	replaceWorkerKeys(t, keys, string(policy))
	if serve(h, "GET", base+"watch", token, nil).Code != 401 || serve(h, "POST", beat, token, hb).Code != 401 {
		t.Fatal("accepted retired credential")
	}
}
