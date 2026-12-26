package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/pki"
	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/testpipe"
)

// Only this synthetic fixture starts controllers and processes from a seed.
// A real snapshot drill must never run the workloads in its input.
func TestSnapshotMachineLoss(t *testing.T) {
	key, _, archive, _ := snapshotFixture(t)
	old, next := strings.Repeat("ab", 32), strings.Repeat("cd", 32)
	var rehearsal recoveryRehearsal
	var original uint64
	var oldRoots *x509.CertPool
	if !t.Run("source", func(t *testing.T) {
		peers := []string{"10.0.0.1:4650", "10.0.0.2:4650", "10.0.0.3:4650", "10.0.0.4:4650", "10.0.0.5:4650"}
		backup := server.BackupPrefix + strings.Repeat("ef", 32)
		c := startRecoveryCluster(t, peers, old, backup, "")
		// Lose two successive leaders. A majority can still schedule new work
		// and commit the barrier for an online backup.
		c.lose(c.leader().Raft().Leader())
		c.apply("kind: Config\nname: before\nspec: {data: {check: sample}}\n")
		c.lose(c.leader().Raft().Leader())
		oldRoots = c.roots
		c.installSigner()
		c.apply(`kind: Secret
name: app
spec: {data: {input: sample}}
---
kind: Service
name: consumer
spec:
  run:
    exec: >-
      sh -c 'while :; do
      if test -f request; then
      read -r query < request && rm request &&
      test "$CHECK" = sample && test "$INPUT" = "$CHECK" &&
      echo "$NOTHING_NODE:$query" > response || exit 1;
      fi; sleep 0.05; done'
    env: {INPUT: '${secret.app.input}', CHECK: '${config.before.check}'}
`)
		original = c.runConsumer("original", "10.2.0.1")
		rehearsal.write(c, "before-one")
		rehearsal.write(c, "before-two")
		rehearsal.cut = len(rehearsal.writes)
		if err := c.save(c.ctx, backup, key, archive); err != nil {
			t.Fatal(err)
		}
		rehearsal.write(c, "after-one")
		rehearsal.write(c, "after-two")
		leader := c.leader().Raft().Leader()
		for id := range c.servers {
			if id != leader {
				rehearsal.quorumLoss = time.Now()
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

	recoveryStart := time.Now()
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
	if !slices.Equal(s.Raft().Peers(), peers) {
		t.Fatal("wrong replacement membership")
	}
	stale := c.transport(oldRoots)
	defer stale.CloseIdleConnections()
	req, err := http.NewRequestWithContext(c.ctx, "GET", c.addrs[0]+"/v1/status", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := stale.RoundTrip(req)
	if resp != nil {
		resp.Body.Close()
	}
	var unknown x509.UnknownAuthorityError
	if !errors.As(err, &unknown) {
		t.Fatalf("expected old trust roots to reject the replacement certificate: %v", err)
	}
	if c.request(s, "GET", "/v1/status", old, "") != http.StatusUnauthorized {
		t.Fatal("old credential accepted")
	}
	if s.Store().Get(spec.KindSecret, server.CASecret) != nil || c.request(s, "POST", "/v1/certificates", next, `{"request":"sample"}`) != http.StatusNotFound {
		t.Fatal("replacement inherited the original signer")
	}
	c.installSigner()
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
	rehearsal.report(c, recoveryStart, time.Now())
}

type recoveryCluster struct {
	t         *testing.T
	ctx       context.Context
	token     string
	ca, caKey []byte
	roots     *x509.CertPool
	endpoints sync.Map // voter ID to *recoveryEndpoint
	servers   map[string]*server.Server
	client    *http.Client
	addrs     []string
}

func startRecoveryCluster(t *testing.T, peers []string, token, backup, seed string) *recoveryCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	c := &recoveryCluster{t: t, ctx: ctx, token: token, servers: make(map[string]*server.Server)}
	var err error
	c.ca, c.caKey, err = pki.NewCA("recovery", 30)
	if err != nil {
		t.Fatal(err)
	}
	c.roots = x509.NewCertPool()
	if !c.roots.AppendCertsFromPEM(c.ca) {
		t.Fatal("invalid recovery CA")
	}
	c.client = &http.Client{Transport: c.transport(c.roots)}
	t.Cleanup(c.client.CloseIdleConnections)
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
		t.Cleanup(func() {
			if c.servers[id] != nil {
				c.lose(id)
			}
		})
		c.serve(id, s.Authenticated(s.Handler()))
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
	if ep, ok := c.endpoints.LoadAndDelete(id); ok {
		ep.(*recoveryEndpoint).srv.Close()
	}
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
	req, err := http.NewRequestWithContext(c.ctx, method, "https://"+s.Raft().Leader()+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

type recoveryEndpoint struct {
	ln  *testpipe.Listener
	srv *http.Server
}

// No socket or fallback transport, even when a voter is unavailable.
func (c *recoveryCluster) transport(roots *x509.CertPool) *http.Transport {
	return &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, TLSHandshakeTimeout: 3 * time.Second,
		DialContext: func(ctx context.Context, network, id string) (net.Conn, error) {
			ep, ok := c.endpoints.Load(id)
			if !ok {
				return nil, net.ErrClosed
			}
			return ep.(*recoveryEndpoint).ln.DialContext(ctx, network, id)
		}}
}

func (c *recoveryCluster) serve(id string, h http.Handler) {
	host, _, err := net.SplitHostPort(id)
	if err != nil {
		c.t.Fatal(err)
	}
	key, err := pki.NewKey()
	if err != nil {
		c.t.Fatal(err)
	}
	req, err := pki.NewRequest(key, []string{host})
	if err != nil {
		c.t.Fatal(err)
	}
	cert, err := pki.Sign(c.ca, c.caKey, req, 5)
	if err != nil {
		c.t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil {
		c.t.Fatal(err)
	}
	ln := testpipe.New()
	srv := &http.Server{Handler: h, TLSConfig: &tls.Config{Certificates: []tls.Certificate{pair}}, ErrorLog: log.New(io.Discard, "", 0)}
	c.endpoints.Store(id, &recoveryEndpoint{ln, srv})
	go srv.ServeTLS(ln, "", "")
}

// Verify that the installed signer actually issues certificates under the
// same CA the clients use, before backup and again after replacement.
func (c *recoveryCluster) installSigner() {
	c.apply(fmt.Sprintf("kind: Secret\nname: cluster-ca\nspec: {data: {cert: %q, key: %q}}\n", c.ca, c.caKey))
	key, err := pki.NewKey()
	if err != nil {
		c.t.Fatal(err)
	}
	names := []string{"worker.example.com"}
	csr, err := pki.NewRequest(key, names)
	if err != nil {
		c.t.Fatal(err)
	}
	client := api.Client{HTTP: c.client, Token: c.token, Addrs: []string{"https://" + c.leader().Raft().Leader()}}
	var out struct{ Certificate string }
	if err := client.Do(c.ctx, "POST", "/v1/certificates", map[string]string{"request": string(csr)}, &out); err != nil {
		c.t.Fatal("active cluster signer failed")
	}
	if err := pki.Check(c.ca, []byte(out.Certificate), key, names, 1); err != nil {
		c.t.Fatal(err)
	}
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
	var probed uint64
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
			work := filepath.Join(dir, "instances", in.Name)
			query := fmt.Sprintf("probe-%d", in.UID)
			if probed != in.UID {
				// Publish a complete request only after the agent reports Ready.
				pending := filepath.Join(work, "pending")
				snapshotWrite(t, pending, []byte(query+"\n"))
				if err := os.Rename(pending, filepath.Join(work, "request")); err != nil {
					t.Fatal(err)
				}
				probed = in.UID
			}
			b, err := os.ReadFile(filepath.Join(work, "response"))
			if err == nil && string(b) == name+":"+query+"\n" {
				return in.UID
			}
		}
		select {
		case <-c.ctx.Done():
			t.Fatal("consumer did not answer the probe on " + name)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
