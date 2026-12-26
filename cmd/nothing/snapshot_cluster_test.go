package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// Only this synthetic fixture starts controllers and processes from a seed.
// A real snapshot drill must never run the workloads in its input.
func TestSnapshotMachineLoss(t *testing.T) {
	key, _, archive, _ := snapshotFixture(t)
	old, next := strings.Repeat("ab", 32), strings.Repeat("cd", 32)
	var original uint64
	if !t.Run("source", func(t *testing.T) {
		peers := []string{"10.0.0.1:4650", "10.0.0.2:4650", "10.0.0.3:4650", "10.0.0.4:4650", "10.0.0.5:4650"}
		backup := server.BackupPrefix + strings.Repeat("ef", 32)
		c := startRecoveryCluster(t, peers, old, backup, "")
		// Lose two successive leaders. A majority can still schedule new work
		// and commit the barrier for an online backup.
		c.lose(c.leader().Raft().Leader())
		c.apply("kind: Config\nname: before\nspec: {data: {check: sample}}\n")
		c.lose(c.leader().Raft().Leader())
		c.apply(`kind: Secret
name: cluster-ca
spec: {data: {cert: sample, key: sample}}
---
kind: Secret
name: app
spec: {data: {input: sample}}
---
kind: Service
name: consumer
spec:
  run:
    exec: sh -c 'test -n "$INPUT" && test "$INPUT" = "$CHECK" && echo "$NOTHING_NODE" > started && exec sleep 60'
    env: {INPUT: '${secret.app.input}', CHECK: '${config.before.check}'}
`)
		original = c.runConsumer("original", "10.2.0.1")
		if err := c.save(c.ctx, backup, key, archive); err != nil {
			t.Fatal(err)
		}
		c.apply("kind: Config\nname: after\nspec: {data: {lost: later}}\n")
		leader := c.leader().Raft().Leader()
		for id := range c.servers {
			if id != leader {
				c.lose(id)
				break
			}
		}
		ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
		defer cancel()
		missing := archive + ".minority"
		if err := c.save(ctx, backup, key, missing); err == nil {
			t.Fatal("saved without quorum")
		}
		if _, err := os.Stat(missing); !os.IsNotExist(err) {
			t.Fatal("minority published an archive")
		}
		// Lose the remaining servers before the agent. All machine directories
		// and the entire in-memory transport disappear with this subtest.
		for id := range c.servers {
			c.lose(id)
		}
	}) {
		return
	}

	dir := t.TempDir()
	oldFile, newFile := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	snapshotWrite(t, oldFile, []byte(old))
	snapshotWrite(t, newFile, []byte(next))
	seed := filepath.Join(dir, "seed")
	peers := []string{"10.1.0.1:4650", "10.1.0.2:4650", "10.1.0.3:4650"}
	args := []string{"recover", "-isolated", "-omit-cluster-ca", "-in", archive, "-key-file", key, "-dir", seed, "-old-token-file", oldFile, "-new-token-file", newFile}
	for _, p := range peers {
		args = append(args, "-peer", p)
	}
	if err := snapshotCmd(t.Context(), io.Discard, args); err != nil {
		t.Fatal(err)
	}
	c := startRecoveryCluster(t, peers, next, "", seed)
	s := c.leader()
	if !slices.Equal(s.Raft().Peers(), peers) || s.Store().Get(spec.KindConfig, "after") != nil {
		t.Fatal("wrong membership or recovery point")
	}
	if c.request(s, "GET", "/v1/status", old, "") != http.StatusUnauthorized {
		t.Fatal("old credential accepted")
	}
	if s.Store().Get(spec.KindSecret, server.CASecret) != nil || c.request(s, "POST", "/v1/certificates", next, `{"request":"sample"}`) != http.StatusNotFound {
		t.Fatal("replacement inherited the original signer")
	}
	originalNode := s.Store().Get(spec.KindNode, "original")
	if originalNode == nil {
		t.Fatal("lost the original Node spec")
	}
	n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](originalNode)
	if err != nil || n.Status.Ready || n.Status.IP != "" {
		t.Fatal("old node still advertised")
	}
	if fresh := c.runConsumer("replacement", "10.3.0.1"); fresh <= original {
		t.Fatal("reused a pre-loss assignment")
	}
}

type recoveryCluster struct {
	t        *testing.T
	ctx      context.Context
	token    string
	handlers sync.Map
	servers  map[string]*server.Server
	client   *http.Client
	addrs    []string
}

func startRecoveryCluster(t *testing.T, peers []string, token, backup, seed string) *recoveryCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	c := &recoveryCluster{t: t, ctx: ctx, token: token, servers: make(map[string]*server.Server)}
	// Synthetic TLS metadata for the HTTPS-only API. No socket or fallback
	// transport, including for Raft, even when a voter is unavailable.
	c.client = &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, ok := c.handlers.Load(r.URL.Host)
		if !ok || r.URL.Scheme != "https" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		req := r.Clone(r.Context())
		req.TLS = &tls.ConnectionState{}
		h.(http.Handler).ServeHTTP(w, req)
	})}}
	for _, id := range peers {
		dir := t.TempDir()
		if seed != "" {
			for _, name := range []string{"snapshot.json", "state.json"} {
				snapshotWrite(t, filepath.Join(dir, name), snapshotRead(t, filepath.Join(seed, name)))
			}
		}
		cfg := server.Config{ID: id, Dir: dir, Peers: peers, Token: token, HTTP: c.client, Scheme: "https",
			Tick: 100 * time.Millisecond, RaftHeartbeat: 20 * time.Millisecond, RaftElection: 250 * time.Millisecond}
		if backup != "" {
			cfg.BackupTokenSHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte(backup)))
		}
		s, err := server.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.servers[id] = s
		c.handlers.Store(id, s.Authenticated(s.Handler()))
		t.Cleanup(func() {
			if c.servers[id] != nil {
				c.lose(id)
			}
		})
		c.addrs = append(c.addrs, "https://"+id)
	}
	var voters []*raft.Node
	for _, s := range c.servers {
		voters = append(voters, s.Raft())
	}
	if _, err := recoveryLeader(ctx, voters); err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *recoveryCluster) lose(id string) {
	c.handlers.Delete(id)
	s := c.servers[id]
	delete(c.servers, id)
	// Stop Raft first so a lost leader cannot hand off to a successor.
	if err := s.Raft().Close(); err != nil {
		c.t.Error(err)
	}
	if err := s.Close(); err != nil {
		c.t.Error(err)
	}
}

func (c *recoveryCluster) leader() *server.Server {
	c.t.Helper()
	for {
		for _, s := range c.servers {
			if s.Raft().Ready() {
				return s
			}
		}
		select {
		case <-c.ctx.Done():
			c.t.Fatal("no replacement leader")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (c *recoveryCluster) request(s *server.Server, method, path, token, body string) int {
	req := httptest.NewRequestWithContext(c.ctx, method, "https://cluster"+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	s.Authenticated(s.Handler()).ServeHTTP(rec, req)
	return rec.Code
}

func (c *recoveryCluster) apply(body string) {
	c.t.Helper()
	if code := c.request(c.leader(), "POST", "/v1/apply", c.token, body); code != http.StatusOK {
		c.t.Fatalf("apply: HTTP %d", code)
	}
}

func (c *recoveryCluster) save(ctx context.Context, backup, key, archive string) error {
	return snapshotWithClient(ctx, io.Discard, []string{"save", "-online", "-key-file", key, "-out", archive}, func() (*api.Client, error) {
		return &api.Client{HTTP: c.client, Token: backup, Addrs: c.addrs}, nil
	})
}

func (c *recoveryCluster) runConsumer(name, ip string) uint64 {
	t := c.t
	t.Helper()
	dir := t.TempDir()
	a := node.New(node.Config{Name: name, Address: name + ":4650", IP: ip, DataDir: dir,
		API: &api.Client{HTTP: c.client, Token: c.token, Addrs: c.addrs}, Runtimes: []node.Runtime{node.ExecRuntime()},
		HeartbeatEvery: 100 * time.Millisecond, LeaveWithin: 200 * time.Millisecond})
	ctx, cancel := context.WithCancel(c.ctx)
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	for {
		instances, _ := c.leader().Store().List(spec.KindInstance, nil)
		for _, o := range instances {
			in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
			if err != nil {
				t.Fatal(err)
			}
			if in.Owner != "Service/consumer" || !in.Status.Ready {
				continue
			}
			if in.Spec.Node != name {
				t.Fatal("stale ready instance")
			}
			b, err := os.ReadFile(filepath.Join(dir, "instances", in.Name, "started"))
			if err == nil && string(b) == name+"\n" {
				return in.UID
			}
		}
		select {
		case <-c.ctx.Done():
			t.Fatal("consumer did not verify its inputs on " + name)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
