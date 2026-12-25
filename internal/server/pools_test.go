package server

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/cloud"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

type testGroup struct {
	removed  []string
	onRemove func()
}

func (g *testGroup) Size(context.Context) (int, error) { return 1, nil }
func (g *testGroup) Resize(context.Context, int) error { return nil }
func (g *testGroup) Remove(_ context.Context, id string) error {
	g.removed = append(g.removed, id)
	if g.onRemove != nil {
		g.onRemove()
	}
	return nil
}

// A machine taken out of its group takes its node with it, though the
// node's last heartbeat landed while the cloud was asked.
func TestPoolRemovesTheNodeDespiteAHeartbeat(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	g := &testGroup{}
	s.cfg.Groups = func(*spec.PoolSpec, map[string]string) (cloud.Group, error) { return g, nil }
	results(t, call(t, s, "POST", "/v1/apply", tok, `
kind: Secret
name: aws
spec: {data: {accessKeyId: AKID, secretAccessKey: s}}
---
kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: 3
  aws: {region: us-east-1, group: workers, secret: aws}
`))
	hb := node.Heartbeat{Status: spec.NodeStatus{IP: "10.0.0.1", Address: "n1:4650", Ready: true, Runtimes: []string{"exec"}}}
	if rec := call(t, s, "POST", "/v1/nodes/n1/heartbeat", tok, hb); rec.Code != 200 {
		t.Fatalf("heartbeat: %d %s", rec.Code, rec.Body)
	}
	g.onRemove = func() {
		cur := s.Store().Get(spec.KindNode, "n1")
		if _, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Status(spec.KindNode, "n1", cur.Status)}}); err != nil {
			t.Error(err)
		}
	}
	p, err := spec.Decode[spec.PoolSpec, spec.PoolStatus](s.Store().Get(spec.KindPool, "cloud"))
	if err != nil {
		t.Fatal(err)
	}
	p.Status.Removing = map[string]time.Time{"n1": time.Now().Add(-time.Hour)}
	// Even an expired drain must wait for reboot recovery.
	j := &spec.Job{Meta: spec.Meta{Kind: spec.KindJob, Name: "update"}, Status: spec.JobStatus{Phase: spec.JobFailed, Generation: 1, Maintenance: &spec.MaintenanceStatus{Target: "n1", Reboot: true, Until: time.Now().Add(time.Hour)}}}
	j.Spec.Maintenance = &spec.Maintenance{}
	if _, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Put(j.Object())}}); err != nil {
		t.Fatal(err)
	}
	if err := s.syncPool(t.Context(), p, map[string]*poolGroup{}); err != nil || len(g.removed) != 0 {
		t.Fatalf("removed reserved node: %v %v", g.removed, err)
	}
	if _, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Delete(j.Kind, j.Name)}}); err != nil {
		t.Fatal(err)
	}
	if err := s.syncPool(t.Context(), p, map[string]*poolGroup{}); err != nil {
		t.Fatal(err)
	}
	if len(g.removed) != 1 || g.removed[0] != "n1" {
		t.Fatalf("removed %v", g.removed)
	}
	if s.Store().Get(spec.KindNode, "n1") != nil {
		t.Fatal("the machine is gone and its node is still there")
	}
}

// A pool's cloud client holds the cloud's token: it's made again when the
// pool's spec or its secret changes, not every time its status does,
// which is all the time while it grows or shrinks.
func TestPoolKeepsItsClientThroughStatusChanges(t *testing.T) {
	ss, _ := cluster(t, 1)
	s, _ := leader(t, ss)
	made := 0
	s.cfg.Groups = func(*spec.PoolSpec, map[string]string) (cloud.Group, error) { made++; return &testGroup{}, nil }
	const pool = `
kind: Pool
name: cloud
spec:
  labels: {pool: cloud}
  max: %d
  aws: {region: us-east-1, group: workers, secret: aws}
`
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Secret\nname: aws\nspec: {data: {accessKeyId: AKID, secretAccessKey: s}}\n---"+fmt.Sprintf(pool, 3)))
	groups := map[string]*poolGroup{}
	get := func() *spec.Pool {
		t.Helper()
		p, err := spec.Decode[spec.PoolSpec, spec.PoolStatus](s.Store().Get(spec.KindPool, "cloud"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.poolGroup(p, groups); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := get()
	for i := range 5 {
		p.Status.Desired, p.Status.Message = i%3, fmt.Sprint("pass ", i)
		st, _ := json.Marshal(p.Status)
		if res, err := s.apply(t.Context(), &store.Batch{Ops: []store.Op{store.Status(spec.KindPool, "cloud", st)}}); err != nil || res.Err() != nil {
			t.Fatal(err, res.Err())
		}
		if q := get(); q.Version == p.Version {
			t.Fatal("the status write didn't move the version")
		} else {
			p = q
		}
	}
	if made != 1 {
		t.Fatalf("the client was made %d times over 5 status changes, want once", made)
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, fmt.Sprintf(pool, 4)))
	get()
	if made != 2 {
		t.Fatalf("made %d times after a spec change, want 2", made)
	}
	results(t, call(t, s, "POST", "/v1/apply", tok, "kind: Secret\nname: aws\nspec: {data: {accessKeyId: AKID2, secretAccessKey: s}}\n"))
	get()
	if made != 3 {
		t.Fatalf("made %d times after the secret changed, want 3", made)
	}
}
