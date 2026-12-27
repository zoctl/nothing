// Package server is a cluster server: a Raft member holding the objects,
// the HTTP API, and, on the leader, the controllers that move the
// cluster toward its specs.
package server

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/cloud"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Ceiling lets a rolling control upgrade bound older supervisors that
// still report zero (unknown). A smaller local offer always wins.
type Ceiling struct {
	CPU    int `json:"cpu"`
	Memory int `json:"memory"`
}

func (c Ceiling) bound(s *spec.NodeStatus) {
	if s.CPU == 0 || s.CPU > c.CPU {
		s.CPU = c.CPU
	}
	if s.Memory == 0 || s.Memory > c.Memory {
		s.Memory = c.Memory
	}
}

type Config struct {
	CapacityCeilings  map[string]Ceiling
	ID                string   // this server's advertised host:port; its Raft ID
	Peers             []string // every server's host:port, this one included
	Dir               string   // Raft's directory
	Token             string   // cluster token; also keys the secrets
	Namespaces        Namespaces
	StageSigner       *StageSigner
	Workers           Workers // trusted placements, identical on every server
	WorkerNetwork     *WorkerNetwork
	WorkerKeysFile    string // optional, active credentials for those workers
	OperatorRolesFile string
	BackupTokenSHA256 string // optional, only for TLS checkpoint export
	BackupKeysFile    string // live expiring checkpoint grants instead of a static digest

	// HTTP carries Raft, forwarded writes and log requests to agents.
	// Scheme is http or https.
	HTTP          *http.Client
	Scheme        string
	PlainFallback bool // transport can retry in cleartext during a TLS migration
	// CertEnds is when the certificate this server answers with ends,
	// for its metrics; nil without TLS.
	CertEnds func() time.Time

	HeartbeatTTL time.Duration // a node silent this long is down (30s)
	GCAge        time.Duration // finished service instances stay this long (15m)
	NodeGC       time.Duration // down nodes are forgotten after this (24h)
	Tick         time.Duration // controllers run at least this often (1s)
	// ServerGC takes a server that hasn't answered the leader for this
	// long out of Raft, as long as three stay; off when 0.
	ServerGC       time.Duration
	RaftEvents     bool // include elections and voter changes in the cluster history
	DecisionEvents bool // retain placement and maintenance decisions
	Audit          bool // retain committed mutations separately from cluster events
	// PoolEvery is how often the leader makes the clouds match the pools
	// (15s); Groups makes a pool's cloud client (the real clouds when nil).
	PoolEvery time.Duration
	Groups    func(*spec.PoolSpec, map[string]string) (cloud.Group, error)

	RaftHeartbeat, RaftElection time.Duration // tests shorten these
	SnapshotEvery               uint64
	Logf                        func(format string, args ...any)
}

type Server struct {
	cfg         Config
	tenants     tenantPolicy
	raft        *raft.Node
	store       *store.Store
	seal        *sealer
	export      sync.Mutex // at most one checkpoint in memory for download
	workerKeys  workerKeyCache
	operators   operatorCache
	traffic     canaryTraffic
	approvalKey [32]byte // approvals last at most one leader term, never across restarts

	mu           sync.Mutex
	beats        map[string]time.Time
	beatVersions map[string]uint64    // Node versions confirmed by a heartbeat this term
	workerBeats  map[string]string    // digest used for the last heartbeat, leader-local
	leases       map[int64]time.Time  // KV leases' last keepalive, on the leader
	gone         map[string]time.Time // nodes whose machines a pool ended, on the leader
	leaderTerm   uint64
	leaderSince  time.Time
	watched      map[string]*watched // each kind's objects as the agents' watch sends them

	views ctrl.Cache // the controllers' decoded objects; loop's alone

	beforeWrite func() // tests: runs between a handler's read and its write

	stop     chan struct{}
	stopOnce sync.Once
	closeErr error
	wg       sync.WaitGroup
}

func New(cfg Config) (*Server, error) {
	if err := cfg.Namespaces.Validate(cfg.Token, cfg.Scheme == "https" && !cfg.PlainFallback); err != nil {
		return nil, err
	}
	if err := ValidateOperatorRoles(cfg.OperatorRolesFile, cfg.Token, cfg.Scheme == "https" && !cfg.PlainFallback); err != nil {
		return nil, err
	}
	if err := cfg.StageSigner.Validate(cfg.Token, cfg.Scheme == "https" && !cfg.PlainFallback); err != nil {
		return nil, err
	}
	if cfg.Audit && !clusterKey(cfg.Token) {
		return nil, errors.New("audit requires the cluster token")
	}
	if err := ValidateBackup(cfg.Token, cfg.BackupTokenSHA256, cfg.BackupKeysFile, cfg.Scheme == "https" && !cfg.PlainFallback); err != nil {
		return nil, err
	}
	if len(cfg.Workers) > 0 || cfg.WorkerKeysFile != "" || cfg.WorkerNetwork != nil {
		if cfg.Scheme != "https" || !clusterKey(cfg.Token) || cfg.PlainFallback {
			return nil, errors.New("scoped workers need HTTPS without plain fallback and a cluster token")
		}
		if err := cfg.WorkerNetwork.Validate(cfg.ID, cfg.Peers, cfg.Workers, cfg.WorkerKeysFile); err != nil {
			return nil, err
		}
	}
	if cfg.HeartbeatTTL == 0 {
		cfg.HeartbeatTTL = 30 * time.Second
	}
	if cfg.Tick == 0 {
		cfg.Tick = time.Second
	}
	if cfg.PoolEvery == 0 {
		cfg.PoolEvery = 15 * time.Second
	}
	if cfg.Groups == nil {
		cfg.Groups = defaultGroups
	}
	if cfg.Scheme == "" {
		cfg.Scheme = "http"
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	s := &Server{cfg: cfg, store: store.New(), seal: newSealer(cfg.Token), beats: map[string]time.Time{}, leases: map[int64]time.Time{}, gone: map[string]time.Time{}, stop: make(chan struct{})}
	policy, err := cfg.tenantPolicy()
	if err != nil {
		return nil, err
	}
	s.tenants = policy
	s.workerKeys.network = cfg.WorkerNetwork
	rand.Read(s.approvalKey[:])
	rc := raft.Config{
		ID: cfg.ID, Peers: cfg.Peers, Dir: cfg.Dir, FSM: s.store,
		Transport: &raft.HTTPTransport{Client: cfg.HTTP, Scheme: cfg.Scheme, Token: cfg.Token},
		Heartbeat: cfg.RaftHeartbeat, ElectionTimeout: cfg.RaftElection, Logf: cfg.Logf,
		SnapshotEvery: cfg.SnapshotEvery,
	}
	if cfg.RaftEvents || cfg.Audit {
		rc.Transition = s.raftEvent
	}
	n, err := raft.New(rc)
	if err != nil {
		return nil, err
	}
	if len(cfg.Workers) > 0 || cfg.WorkerNetwork != nil {
		// The membership recovered from disk can differ from the seeds.
		if err := cfg.WorkerNetwork.Validate(cfg.ID, n.Peers(), cfg.Workers, cfg.WorkerKeysFile); err != nil {
			n.Close()
			return nil, err
		}
	}
	s.raft = n
	s.wg.Add(2)
	go s.loop()
	go s.poolLoop()
	return s, nil
}

// Close stops the server and its Raft node; calling it again does nothing.
func (s *Server) Close() error {
	s.stopOnce.Do(func() {
		close(s.stop)
		s.wg.Wait()
		// A leader gives its place away first: the cluster goes on at
		// once, not after an election timeout without one. Servers of a
		// version before this don't take it, and the election they hold
		// is what stopping a leader always cost.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		if err := s.raft.Handoff(ctx); err != nil {
			s.cfg.Logf("server: %v", err)
		}
		cancel()
		s.closeErr = s.raft.Close()
	})
	return s.closeErr
}

func (s *Server) Store() *store.Store { return s.store }
func (s *Server) Raft() *raft.Node    { return s.raft }

// AddServer makes the server at addr (its advertise host:port) a Raft
// voter once it has caught up; RemoveServer takes one out. Leader only.
func (s *Server) AddServer(ctx context.Context, addr string) error {
	if s.cfg.WorkerNetwork.conflicts(addr) {
		return errors.New("server needs an IP outside workerNetwork")
	}
	for _, worker := range s.cfg.Workers {
		if worker.Address == addr {
			return errors.New("a static worker cannot join Raft")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	return s.raft.AddVoter(ctx, addr)
}

func (s *Server) RemoveServer(ctx context.Context, addr string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return s.raft.RemoveVoter(ctx, addr)
}

// Join asks seeds (base URLs) to add this server until it's a voter or ctx
// ends. A server that starts outside the configuration runs it.
func (s *Server) Join(ctx context.Context, seeds []string) {
	c := &api.Client{Addrs: seeds, HTTP: s.cfg.HTTP, Token: s.cfg.Token}
	for wait := time.Second; ; wait = min(wait*2, 30*time.Second) {
		if slices.Contains(s.raft.Peers(), s.cfg.ID) {
			return
		}
		err := c.Do(ctx, http.MethodPost, "/v1/raft/join", map[string]string{"id": s.cfg.ID}, nil)
		if err == nil {
			s.cfg.Logf("raft: joined as %s", s.cfg.ID)
			return
		}
		s.cfg.Logf("raft: joining: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// collectServers takes long-silent servers out of Raft (ServerGC).
func (s *Server) collectServers(ctx context.Context) {
	if s.cfg.ServerGC <= 0 {
		return
	}
	silent := s.raft.Silent()
	if len(silent) < 3 { // leader plus the rest; never below three
		return
	}
	for id, d := range silent {
		if d > s.cfg.ServerGC {
			s.cfg.Logf("raft: removing %s, silent for %s", id, d.Round(time.Second))
			if err := s.RemoveServer(ctx, id); err != nil {
				s.cfg.Logf("raft: removing %s: %v", id, err)
			}
			return // one change at a time
		}
	}
}

// ScrapeToken is the token that reads only the metrics and the scrape
// targets, for a Prometheus or vmagent: it can't write, read secrets or
// give back the cluster token it comes from.
func ScrapeToken(token string) string {
	m := hmac.New(sha256.New, []byte(token))
	m.Write([]byte("nothing scrape"))
	return hex.EncodeToString(m.Sum(nil))
}

type grant struct {
	observer   string
	promoter   promotionGrant
	admin      namespaceAdmin
	push       pushGrant
	permission string
	roles      *operatorRoles
	runToken   bool
}

// Keep the decision independent of dispatch. A scope check never needs to
// invoke a handler, even for an operation such as a workflow run.
func apiPolicy(token string) func(*http.Request) (grant, error) {
	want := []byte("Bearer " + token)
	scrape := []byte("Bearer " + ScrapeToken(token))
	return func(r *http.Request) (grant, error) {
		auth := r.Header.Get("Authorization")
		if len(r.Header.Values("Authorization")) > 1 || strings.HasPrefix(auth, "Bearer "+workerPrefix) || strings.HasPrefix(auth, "Bearer "+BackupPrefix) ||
			strings.HasPrefix(auth, "Bearer "+api.NamespaceAdminPrefix) || strings.HasPrefix(auth, "Bearer "+api.PushPrefix) {
			return grant{}, errors.New("invalid credentials")
		}
		if credential, ok := strings.CutPrefix(auth, "Bearer "); ok && strings.HasPrefix(credential, PromoterPrefix) {
			return promoterPolicy(r, token, credential, time.Now().Unix())
		}
		if strings.HasPrefix(auth, "Bearer "+observerPrefix) {
			name := observerName(r, token, strings.TrimPrefix(auth, "Bearer "), time.Now().Unix())
			if name == "" {
				return grant{}, errors.New("invalid observer request")
			}
			return grant{observer: name, permission: observerPermission(r.URL.Path)}, nil
		}
		got := []byte(auth)
		if token == "" || subtle.ConstantTimeCompare(got, want) == 1 {
			return grant{}, nil
		}
		if r.Method == http.MethodGet && (r.URL.Path == "/v1/metrics" || r.URL.Path == "/v1/targets") &&
			subtle.ConstantTimeCompare(got, scrape) == 1 {
			return grant{}, nil
		}
		if wf, ok := runTokenPath(r); ok && subtle.ConstantTimeCompare(got, []byte("Bearer "+RunToken(token, wf))) == 1 {
			return grant{runToken: true}, nil
		}
		return grant{}, errors.New("needs the cluster token")
	}
}

func (s *Server) adminBearer(r *http.Request) bool {
	auth := r.Header.Values("Authorization")
	return len(auth) == 1 && subtle.ConstantTimeCompare([]byte(auth[0]), []byte("Bearer "+s.cfg.Token)) == 1
}

// Auth accepts the cluster token, a scrape token for metrics and targets,
// a workflow's run token, a named observer for selected TLS reads or a named
// promoter for one TLS write. Workers and backups authenticate separately.
func Auth(token string, h http.Handler) http.Handler {
	return authorize(apiPolicy(token), h)
}

func authorize(check func(*http.Request) (grant, error), h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g, err := check(r)
		if err != nil {
			writeErr(w, http.StatusUnauthorized, err)
			return
		}
		if g.observer != "" {
			ctx := r.Context()
			if r.URL.Path == "/v1/events" {
				ctx = context.WithValue(ctx, eventObserverKey{}, g.observer)
			} else if leaderObserverPath(r.URL.Path) {
				// Only the HTTPS leader proxy needs this, for reauthentication.
				ctx = context.WithValue(ctx, leaderObserverKey{}, observerBearer(r.Header.Get("Authorization")))
			}
			r = r.Clone(ctx)
			r.Header.Del("Authorization")
			r.Header.Set("X-Nothing-By", "observer "+g.observer)
			w.Header().Set("Cache-Control", "no-store")
		} else if g.promoter.name != "" {
			// Followers must pass the credential on for leader verification.
			ctx := context.WithValue(r.Context(), promotionKey{}, g.promoter)
			if g.roles != nil {
				ctx = context.WithValue(ctx, operatorKey{}, g.roles)
			}
			r = r.Clone(context.WithValue(ctx, auditActorKey{}, "promoter/"+g.promoter.name))
			r.Header.Set("X-Nothing-By", "promoter "+g.promoter.name)
			w.Header().Set("Cache-Control", "no-store")
		} else if g.admin.name != "" {
			ctx := context.WithValue(r.Context(), namespaceAdminKey{}, g.admin)
			ctx = context.WithValue(ctx, operatorKey{}, g.roles)
			r = r.Clone(context.WithValue(ctx, auditActorKey{}, "admin/"+g.admin.name))
			r.Header.Set("X-Nothing-By", "admin "+g.admin.name)
			w.Header().Set("Cache-Control", "no-store")
		} else if g.push.name != "" {
			ctx := context.WithValue(r.Context(), pushKey{}, g.push)
			ctx = context.WithValue(ctx, operatorKey{}, g.roles)
			r = r.Clone(context.WithValue(ctx, auditActorKey{}, "push/"+g.push.name))
			r.Header.Set("X-Nothing-By", "push "+g.push.name)
			w.Header().Set("Cache-Control", "no-store")
		} else if g.runToken {
			wf, _ := runTokenPath(r)
			r = r.Clone(context.WithValue(r.Context(), auditActorKey{}, "run/"+wf))
			r.Header.Set("X-Nothing-By", "run token")
		} else if r.Method == http.MethodPost || r.Method == http.MethodDelete {
			r = r.WithContext(context.WithValue(r.Context(), auditActorKey{}, "admin"))
		}
		h.ServeHTTP(w, r)
	})
}

func newID() string {
	var b [3]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])[:5]
}

// apply writes a batch through Raft, on the leader.
func (s *Server) apply(ctx context.Context, b *store.Batch) (*store.Result, error) {
	b.Time = time.Now().UTC()
	b.DecisionEvents = s.cfg.DecisionEvents
	b.Audit = ""
	if s.cfg.Audit {
		b.Audit, _ = ctx.Value(auditActorKey{}).(string)
		if b.Audit == "" {
			b.Audit = "controller"
		}
	}
	s.armGuards(b)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	check := b.BeforeAppend
	for _, op := range b.Ops {
		if op.IfRollout != nil {
			check = func() error {
				if b.BeforeAppend != nil {
					if err := b.BeforeAppend(); err != nil {
						return err
					}
				}
				return s.store.CheckRollouts(b.Ops)
			}
			break
		}
	}
	check, err := s.quotaCheck(b, check)
	if err != nil {
		return nil, err
	}
	_, delegated := ctx.Value(promotionKey{}).(promotionGrant)
	admin, named := ctx.Value(namespaceAdminKey{}).(namespaceAdmin)
	if named {
		check = expiryGuard(admin.expires, check)
	}
	push, hook := ctx.Value(pushKey{}).(pushGrant)
	if hook {
		check = expiryGuard(push.expires, check)
	}
	if named || hook || delegated && s.cfg.OperatorRolesFile != "" {
		roles, _ := ctx.Value(operatorKey{}).(*operatorRoles)
		check, err = s.operatorGuard(roles, check)
		if err != nil {
			return nil, err
		}
	}
	v, err := s.raft.ApplyIf(ctx, store.Encode(b), check)
	if err != nil {
		return nil, err
	}
	if err, ok := v.(error); ok {
		return nil, err
	}
	return v.(*store.Result), nil
}

// raceTries is how often a write based on a read is made again when
// another write got in between.
const raceTries = 5

// applyFresh writes what plan makes of the state now, and has it plan
// again when the write found the state changed since: the controllers'
// status and the nodes' heartbeats move versions all the time, and they
// aren't a conflict with what somebody asked for. A nil batch is nothing
// to write.
func (s *Server) applyFresh(ctx context.Context, plan func() (*store.Batch, error)) error {
	_, err := s.applyFreshResult(ctx, plan)
	return err
}

// Return the actual committed revision rather than reading back a possibly
// newer object. An unchanged plan returns no result.
func (s *Server) applyFreshResult(ctx context.Context, plan func() (*store.Batch, error)) (*store.Result, error) {
	for try := 1; ; try++ {
		b, err := plan()
		if err != nil || b == nil {
			return nil, err
		}
		if s.beforeWrite != nil {
			s.beforeWrite()
		}
		res, err := s.apply(ctx, b)
		if err == nil {
			err = res.Err()
		}
		if err == nil || !errors.Is(err, store.ErrConflict) || try == raceTries {
			return res, err
		}
	}
}

func (s *Server) loop() {
	defer s.wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { <-s.stop; cancel() }()
	var seen, leaseTerm uint64
	for {
		wait, wcancel := context.WithTimeout(ctx, s.cfg.Tick)
		seen = s.store.Wait(wait, seen)
		wcancel()
		select {
		case <-s.stop:
			return
		case <-time.After(20 * time.Millisecond): // let a burst of writes land
		}
		s.mu.Lock()
		term := s.raft.ReadyTerm()
		s.beginTermLocked(term)
		s.mu.Unlock()
		if term == 0 {
			continue
		}
		if err := s.tick(ctx); err != nil && ctx.Err() == nil {
			s.cfg.Logf("controllers: %v", err)
		}
		s.collectServers(ctx)
		s.expireLeases(ctx, leaseTerm != term)
		leaseTerm = term
	}
}

// A worker may heartbeat before the controller loop notices the election.
// Seed the grace period once, before recording any evidence for this term.
func (s *Server) beginTermLocked(term uint64) {
	if term == 0 || term == s.leaderTerm {
		return
	}
	s.traffic = canaryTraffic{}
	clear(s.workerBeats)
	s.beatVersions = make(map[string]uint64)
	s.leaderSince, s.leaderTerm = time.Now(), term
	objs, _ := s.store.List(spec.KindNode, nil)
	for _, o := range objs {
		s.beats[o.Name] = s.leaderSince
	}
}

func (s *Server) controllerClock(v *ctrl.View) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v.Seen = maps.Clone(s.beats)
	v.LeaderSince, v.LeaderTerm = s.leaderSince, s.leaderTerm
	for _, j := range v.Jobs {
		if m := j.Spec.Maintenance; m != nil && m.SupervisorVersion != "" && !j.Status.Done() {
			v.BeatVersions = maps.Clone(s.beatVersions)
			break
		}
	}
	v.Now, v.TTL = time.Now().UTC(), s.cfg.HeartbeatTTL
}

func (s *Server) tick(ctx context.Context) error {
	v, errs := s.views.Load(s.store)
	s.controllerClock(v)
	if ops := guardOps(v, len(errs) == 0); len(ops) != 0 {
		if err := s.observeGuards(ctx, v, ops); err != nil {
			return err
		}
		v, errs = s.views.Load(s.store)
		s.controllerClock(v)
	}
	if len(errs) == 0 {
		if err := s.observeCanaries(ctx, v); err != nil {
			return err
		}
	}
	for _, err := range errs {
		s.cfg.Logf("controllers: %v", err)
	}
	v.NewID, v.Leader = newID, s.cfg.ID
	v.GCAge, v.NodeGC = s.cfg.GCAge, s.cfg.NodeGC
	for _, j := range v.Jobs {
		if j.Spec.Maintenance != nil && !j.Status.Done() {
			if len(errs) == 0 {
				v.HealthyVoters = s.raft.HealthyVoters(min(v.TTL, 5*time.Second))
			}
			break
		}
	}
	s.workerGrants(v)
	ops := controllerOps(v)
	if len(ops) == 0 {
		return nil
	}
	b := &store.Batch{Ops: ops, Atomic: v.Atomic}
	if v.CheckPlacementIndex || len(v.PlacementNodes) != 0 || len(v.DisruptionServices) != 0 {
		b.BeforeAppend = func() error { return s.checkPlacement(v) }
	}
	r, err := s.apply(ctx, b)
	if errors.Is(err, store.ErrConflict) {
		return nil // rerun placement with the new heartbeat on the next tick
	}
	if err != nil {
		return err
	}
	// Conflicts are writes that raced a node or a person: the next tick
	// sees the new state.
	for i, e := range r.Errors {
		if e != "" && !strings.Contains(e, store.ErrConflict.Error()) {
			s.cfg.Logf("controllers: %s: %s", opRef(ops[i]), e)
		}
	}
	return nil
}

// Don't commit placements or related stops on stale offers, readings or budgets.
func (s *Server) checkPlacement(v *ctrl.View) error {
	if s.raft != nil && (v.LeaderTerm == 0 || v.LeaderTerm != s.raft.ReadyTerm()) {
		return store.ErrConflict
	}
	for name, version := range v.PlacementNodes {
		n := s.store.Get(spec.KindNode, name)
		if n == nil || n.Version != version || time.Since(v.Seen[name]) > v.TTL {
			return store.ErrConflict
		}
		if node := v.Nodes[name]; node.Status.RecoveryOnly {
			s.mu.Lock()
			fresh := s.heartbeatFreshLocked(node, v.LeaderTerm, time.Now(), nil)
			s.mu.Unlock()
			if !fresh {
				return store.ErrConflict
			}
		}
		grant, scoped := v.WorkerGrants[name]
		if scoped && (!grant.Confirmed || grant.Revision != s.workerKeys.revision.Load() ||
			!time.Now().Before(grant.Expires) || !v.Seen[name].After(v.LeaderSince)) {
			return store.ErrConflict
		}
		if pin := v.Nodes[name].Status.WorkspaceRun; pin != "" {
			run, _, _ := strings.Cut(pin, "/")
			o := s.store.Get(spec.KindRun, run)
			if !scoped || o == nil || v.Runs[run] == nil || o.Version != v.Runs[run].Version {
				return store.ErrConflict
			}
		}
	}
	for name, version := range v.DisruptionServices {
		svc := s.store.Get(spec.KindService, name)
		if svc == nil || svc.Version != version {
			return store.ErrConflict
		}
	}
	if v.CheckPlacementIndex {
		if s.placementIndex() > v.Index {
			return store.ErrConflict
		}
		// An unchanged heartbeat can cancel a loss without a Raft write.
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, name := range v.ExpiredNodes {
			if s.beats[name].After(v.Seen[name]) {
				return store.ErrConflict
			}
		}
	}
	return nil
}

func opRef(op store.Op) string {
	if op.Object != nil {
		return op.Object.Ref()
	}
	return op.Kind + "/" + op.Name
}

// heartbeat records a node's heartbeat on the leader, writing the node
// when it's new, changed or was down.
func (s *Server) heartbeat(ctx context.Context, name string, hb *node.Heartbeat, grant Worker) error {
	check := s.workerGuard(name, grant)
	term := s.raft.ReadyTerm()
	if err := spec.ValidName(name, 63); err != nil {
		return err
	}
	// Read again when the node was written meanwhile (a cordon, the
	// controllers), so news isn't refused and the agent left to look late.
	var confirmed uint64
	result, err := s.applyFreshResult(ctx, func() (*store.Batch, error) {
		n := &spec.Node{Meta: spec.Meta{Kind: spec.KindNode, Name: name}}
		var version uint64
		if o := s.store.Get(spec.KindNode, name); o != nil {
			old, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
			if err != nil {
				return nil, err
			}
			n, version = old, old.Version
		}
		if version == 0 && hb.Status.Enrolled && s.hasAssignments(name) {
			return nil, errors.New("enrollment name has retained assignments")
		}
		st := hb.Status
		if version != 0 && st.Enrolled != n.Status.Enrolled {
			return nil, errors.New("enrollment needs a fresh node name")
		}
		if version != 0 && st.WorkspaceRun != n.Status.WorkspaceRun {
			return nil, errors.New("workspace worker needs a fresh node name")
		}
		st.Ready, st.Since, st.Message = true, n.Status.Since, ""
		if !n.Status.Ready || n.Status.Since.IsZero() {
			st.Since = time.Now().UTC()
		}
		a, _ := json.Marshal(n.Status)
		b, _ := json.Marshal(st)
		if version != 0 && string(a) == string(b) && maps.Equal(n.Labels, hb.Labels) {
			confirmed = version
			return nil, nil
		}
		n.Labels, n.Status = hb.Labels, st
		return &store.Batch{Ops: []store.Op{store.Put(n.Object()).IfVersion(version)}, BeforeAppend: check}, nil
	})
	if err != nil {
		return err
	}
	if result != nil {
		confirmed = result.Objects[0].Version
	}
	// Unchanged reports skip the Raft write, but still extend liveness.
	if check != nil {
		if err := check(); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, worker := s.placement(name)
	// A report crossing an election can't confirm a version for the new
	// leader. Nor can a report overtaken by another Node write.
	if term != 0 && term == s.raft.ReadyTerm() {
		s.beginTermLocked(term)
		s.beatVersions[name] = confirmed
	} else if worker && s.cfg.WorkerKeysFile != "" {
		return raft.ErrLeadershipLost
	} else {
		delete(s.beatVersions, name)
	}
	if worker && s.cfg.WorkerKeysFile != "" {
		if s.workerBeats == nil {
			s.workerBeats = make(map[string]string)
		}
		s.workerBeats[name] = grant.TokenSHA256
	}
	now := time.Now()
	s.beats[name] = now
	if !worker && len(hb.Canaries) > 0 {
		if o := s.store.Get(spec.KindNode, name); o != nil {
			s.traffic.record(name, o.Version, now, s.cfg.HeartbeatTTL, hb.Canaries)
		}
	} else {
		delete(s.traffic.latest, name)
	}
	return nil
}

// sealed is how a Secret's spec rests in the log and the snapshots.
type sealed struct {
	Sealed string `json:"sealed"`
}

func (s *Server) sealSecret(o *spec.Object) error {
	var sp spec.SecretSpec
	if err := json.Unmarshal(o.Spec, &sp); err != nil {
		return err
	}
	b, err := s.seal.seal(o.Name, sp.Data)
	if err != nil {
		return err
	}
	o.Spec, _ = json.Marshal(sealed{base64.StdEncoding.EncodeToString(b)})
	return nil
}

// openSecret returns a Secret's data; reveal false hides the values.
func (s *Server) openSecret(o *spec.Object, reveal bool) (*spec.Object, error) {
	var sl sealed
	if err := json.Unmarshal(o.Spec, &sl); err != nil || sl.Sealed == "" {
		return nil, fmt.Errorf("secret %s isn't sealed", o.Name)
	}
	b, err := base64.StdEncoding.DecodeString(sl.Sealed)
	if err != nil {
		return nil, err
	}
	data, err := s.seal.open(o.Name, b)
	if err != nil {
		return nil, err
	}
	if !reveal {
		for k := range data {
			data[k] = ""
		}
	}
	c := o.Clone()
	c.Spec, _ = json.Marshal(spec.SecretSpec{Data: data})
	c.History = nil
	return c, nil
}
