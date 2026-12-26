// Package raft is a small Raft: leader election with leader stickiness and
// check-quorum, log replication, durable state in one directory, and
// snapshots that compact the log. Membership starts as Config.Peers and
// changes one server at a time through configuration entries in the log
// (AddVoter, RemoveVoter); a new server catches up as a learner first.
package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrNotLeader means this node can't take writes; Leader says who can.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrLeadershipLost means the entry was appended but leadership changed
	// before it was known to commit: it may or may not have been applied.
	ErrLeadershipLost = errors.New("raft: leadership lost before the entry committed")
	// ErrClosed means the node is shut down.
	ErrClosed = errors.New("raft: closed")
	// ErrChanging means another membership change hasn't committed yet.
	ErrChanging = errors.New("raft: a membership change is in progress")
)

// Entry is one log entry. Conf sets the voting members as soon as it's
// in a log, committed or not. Data (including optional transition metadata)
// reaches the FSM only on commit.
type Entry struct {
	Index uint64   `json:"i"`
	Term  uint64   `json:"t"`
	Data  []byte   `json:"d,omitempty"`
	Conf  []string `json:"c,omitempty"`
}

// FSM is the state machine the log drives. Apply runs on one goroutine, in
// index order; its result is returned by Node.Apply on the leader.
type FSM interface {
	Apply(index uint64, data []byte) any
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}

type VoteRequest struct {
	Term      uint64 `json:"term"`
	Candidate string `json:"candidate"`
	LastIndex uint64 `json:"last_index"`
	LastTerm  uint64 `json:"last_term"`
	// PreVote asks whether the vote would be granted in Term, without
	// either side changing its term or vote.
	PreVote bool `json:"pre_vote,omitempty"`
	// Handoff says the leader asked the candidate to take over, so a
	// voter doesn't hold on to that leader.
	Handoff bool `json:"handoff,omitempty"`
}

type VoteResponse struct {
	Term    uint64 `json:"term"`
	Granted bool   `json:"granted"`
}

type AppendRequest struct {
	Term      uint64  `json:"term"`
	Leader    string  `json:"leader"`
	PrevIndex uint64  `json:"prev_index"`
	PrevTerm  uint64  `json:"prev_term"`
	Entries   []Entry `json:"entries,omitempty"`
	Commit    uint64  `json:"commit"`
	// Partial says the leader reads a success's LastIndex as how much of
	// what it sent is on the follower's disk, so a follower with a slow
	// disk may answer before all of it is. Without it (a leader from
	// before) a success means everything sent is on disk.
	Partial bool `json:"partial,omitempty"`
	// Handoff asks a follower that has the whole log to stand for
	// election now: the leader is about to stop.
	Handoff bool `json:"handoff,omitempty"`
}

type AppendResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
	// LastIndex of a refusal is where the leader might try next, less
	// one; of a success, at least how far the follower's log is on disk.
	LastIndex uint64 `json:"last_index"`
	// Handoff says the follower took the leader's Handoff and stands.
	Handoff bool `json:"handoff,omitempty"`
}

type SnapshotRequest struct {
	Term      uint64   `json:"term"`
	Leader    string   `json:"leader"`
	Index     uint64   `json:"index"`
	IndexTerm uint64   `json:"index_term"`
	Peers     []string `json:"peers,omitempty"` // the configuration at Index
	Data      []byte   `json:"data"`
}

type SnapshotResponse struct {
	Term uint64 `json:"term"`
}

// Transport carries the three RPCs to a peer, named by its ID.
type Transport interface {
	Vote(ctx context.Context, peer string, req *VoteRequest) (*VoteResponse, error)
	Append(ctx context.Context, peer string, req *AppendRequest) (*AppendResponse, error)
	InstallSnapshot(ctx context.Context, peer string, req *SnapshotRequest) (*SnapshotResponse, error)
}

type Config struct {
	// ID is this node. When it isn't in Peers it doesn't stand for
	// election until a configuration with it reaches its log: that's a
	// server joining a running cluster.
	ID string
	// Peers are the first voting members. A snapshot or a configuration
	// entry in the log overrides them.
	Peers     []string
	Dir       string
	Transport Transport
	FSM       FSM
	// Transition optionally supplies FSM data for the first entry of a
	// leader's term and for voter changes. Runs under the leader's lock:
	// encode only, no side effects or calls back into Raft.
	Transition func(term uint64, change, id string) []byte
	// Heartbeat is how often the leader sends to idle followers (150ms).
	Heartbeat time.Duration
	// ElectionTimeout is the base; each wait is between it and twice it (1.5s).
	ElectionTimeout time.Duration
	// SnapshotEvery compacts the log after this many applied entries (4096).
	SnapshotEvery uint64
	Logf          func(format string, args ...any)
}

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "candidate", "leader"}[r]
}

type waiter struct {
	term uint64
	ch   chan result
}

type result struct {
	val any
	err error
}

type Node struct {
	cfg   Config
	store *storage

	applyMu sync.Mutex // held while the FSM changes; taken before snapMu and mu
	snapMu  sync.Mutex // held while the snapshot file is written and the log's start moves; taken before mu

	mu       sync.Mutex
	cond     *sync.Cond
	term     uint64
	votedFor string
	preVotes uint64  // the pre-vote round; answers to an older one are dropped
	log      []Entry // log[0] holds the snapshot's index and term
	// The log is put on disk by the syncer, off mu. stable is the last
	// index the log on disk holds as this one does, synced: nothing past
	// it is acknowledged or counted for a commit. rewrite says the log on
	// disk holds entries this one cut and has to be written anew. synced
	// is closed, and made again, whenever stable moves.
	stable  uint64
	rewrite bool
	// compacting is set while a snapshot the applier took is on its way
	// to disk.
	compacting bool
	toSync     *sync.Cond
	synced     chan struct{}
	snapData   []byte
	// trail is the end of what the last compaction cut from the log, in
	// memory only: trail[0] is the entry before the first that can be
	// sent, the last is the entry at log[0]. See compact.
	trail []Entry
	// What the log's writes cost, for Status.
	syncs             uint64
	syncTime, syncMax time.Duration
	commit            uint64
	applied           uint64
	role              Role
	leader            string
	lastContact       time.Time
	deadline          time.Time
	leaderSince       time.Time
	lastBeat          time.Time
	noopIndex         uint64
	// A node starts with its FSM at its last snapshot, which can be
	// thousands of entries old, and only a leader can tell it how far the
	// log is committed. heard is the first call of a leader since the
	// start, catchUp how far that leader had committed, and caught is set
	// for good once the FSM is there. See publish.
	heard     bool
	catchUp   uint64
	caught    bool
	handing   bool // a leader giving its place away takes no more writes
	next      map[string]uint64
	match     map[string]uint64
	lastAck   map[string]time.Time // when the last call a peer answered was sent
	have      []uint64             // advanceCommit's scratch
	busy      map[string]uint64    // the term replicate runs in for a peer
	again     map[string]bool
	peers     []string        // the configuration: the latest in the log
	snapPeers []string        // the configuration at log[0]
	confIndex uint64          // where peers came from; 0 for Config.Peers or the snapshot
	learners  map[string]bool // on the leader: servers catching up before AddVoter adds them
	waiters   map[uint64]waiter
	progress  chan struct{} // only allocated when a conditional append waits for the FSM
	closed    bool
	stop      chan struct{}
	ctx       context.Context // done when the node closes: RPCs in flight are given up
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	// seen is role, leader and readiness for readers that mustn't wait for
	// mu: the term and vote and a snapshot from the leader are synced to
	// disk under mu, and on a slow SD card that can take minutes, which
	// would hold up every request that asks who leads (a write on a
	// follower, a node's heartbeat).
	seen atomic.Pointer[seen]
}

type seen struct {
	role   Role
	leader string
	term   uint64
	ready  bool
	caught bool
}

// publish updates n.seen; it runs with mu held after role, leader,
// applied or noopIndex change.
func (n *Node) publish() {
	if n.progress != nil {
		close(n.progress)
		n.progress = nil
	}
	if !n.caught {
		switch {
		case n.role == Leader:
			n.caught = n.applied >= n.noopIndex
		case n.heard:
			// A leader that has just been elected, after every server
			// started at once, knows no more of what's committed than
			// this node: its first entry applied here says the rest was.
			n.caught = n.applied >= n.catchUp && n.termAt(n.applied) == n.term
		}
	}
	s := seen{role: n.role, leader: n.leader, term: n.term, ready: n.role == Leader && n.applied >= n.noopIndex, caught: n.caught}
	if old := n.seen.Load(); old == nil || *old != s {
		n.seen.Store(&s)
	}
}

// New opens the node's directory, restores the latest snapshot into the
// FSM and starts the node as a follower.
func New(cfg Config) (*Node, error) {
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = 150 * time.Millisecond
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = 1500 * time.Millisecond
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 4096
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	st, err := openStorage(cfg.Dir)
	if err != nil {
		return nil, err
	}
	hs, err := st.loadHardState()
	if err != nil {
		return nil, fmt.Errorf("raft: state: %w", err)
	}
	snap, err := st.loadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("raft: snapshot: %w", err)
	}
	if snap.Index > 0 {
		if err := cfg.FSM.Restore(snap.Data); err != nil {
			return nil, fmt.Errorf("raft: restore: %w", err)
		}
	}
	entries, err := st.loadLog()
	if err != nil {
		return nil, fmt.Errorf("raft: log: %w", err)
	}
	if st.cut > 0 {
		// A write the power cut short, as a rule. Damage further in looks
		// the same and takes everything after it: say so.
		cfg.Logf("raft: %s dropped %d bytes at the end of its log, after %d whole entries", cfg.ID, st.cut, len(entries))
	}
	log := []Entry{{Index: snap.Index, Term: snap.Term}}
	for _, e := range entries {
		if e.Index <= snap.Index {
			continue
		}
		if e.Index != log[len(log)-1].Index+1 {
			return nil, fmt.Errorf("raft: log jumps from %d to %d", log[len(log)-1].Index, e.Index)
		}
		log = append(log, e)
	}
	n := &Node{
		cfg:      cfg,
		store:    st,
		term:     hs.Term,
		votedFor: hs.VotedFor,
		log:      log,
		snapData: snap.Data,
		commit:   snap.Index,
		applied:  snap.Index,
		next:     map[string]uint64{},
		match:    map[string]uint64{},
		lastAck:  map[string]time.Time{},
		busy:     map[string]uint64{},
		again:    map[string]bool{},
		learners: map[string]bool{},
		waiters:  map[uint64]waiter{},
		stop:     make(chan struct{}),
		stable:   log[len(log)-1].Index,
		synced:   make(chan struct{}),
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.snapPeers = snap.Peers
	if len(n.snapPeers) == 0 {
		n.snapPeers = slices.Clone(cfg.Peers)
	}
	n.reconfigure()
	n.cond = sync.NewCond(&n.mu)
	n.toSync = sync.NewCond(&n.mu)
	n.resetDeadline()
	n.publish()
	n.wg.Add(3)
	go n.ticker()
	go n.applier()
	go n.syncer()
	return n, nil
}

// Close stops the node. Pending Apply calls fail with ErrClosed.
func (n *Node) Close() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil
	}
	n.closed = true
	close(n.stop)
	n.cancel()
	n.failWaiters(ErrClosed)
	n.cond.Broadcast()
	n.toSync.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
	n.applyMu.Lock()
	defer n.applyMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.store.close()
}

// Status is a point-in-time view of the node.
type Status struct {
	ID        string `json:"id"`
	Role      string `json:"role"`
	Leader    string `json:"leader"`
	Term      uint64 `json:"term"`
	LastIndex uint64 `json:"last_index"`
	// OnDisk is the last entry this server's disk holds. Syncs counts its
	// writes of the log, SyncSeconds is the time they took and SyncMax
	// the longest: a disk that stalls shows here before it costs a
	// leader its place.
	OnDisk      uint64  `json:"on_disk"`
	Syncs       uint64  `json:"syncs"`
	SyncSeconds float64 `json:"sync_seconds"`
	SyncMax     float64 `json:"sync_max_seconds"`
	Commit      uint64  `json:"commit"`
	Applied     uint64  `json:"applied"`
	// CaughtUp is false until this server has applied what was committed
	// before it started: it answers no reads before.
	CaughtUp bool     `json:"caught_up"`
	Snapshot uint64   `json:"snapshot"`
	Peers    []string `json:"peers"`
	Learners []string `json:"learners,omitempty"`
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID: n.cfg.ID, Role: n.role.String(), Leader: n.leader, Term: n.term,
		LastIndex: n.lastIndex(), Commit: n.commit, Applied: n.applied, CaughtUp: n.caught,
		OnDisk: min(n.stable, n.lastIndex()), Syncs: n.syncs, SyncSeconds: n.syncTime.Seconds(), SyncMax: n.syncMax.Seconds(),
		Snapshot: n.log[0].Index, Peers: slices.Clone(n.peers), Learners: sorted(n.learners),
	}
}

func sorted(m map[string]bool) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// Silent is how long each other voter has gone without answering this
// leader, or nil when this node doesn't lead.
func (n *Node) Silent() map[string]time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader {
		return nil
	}
	out := map[string]time.Duration{}
	now := time.Now()
	for _, p := range n.peers {
		if p != n.cfg.ID {
			out[p] = now.Sub(n.lastAck[p])
		}
	}
	return out
}

// HealthyVoters returns zero unless every voter has copied the committed log
// and answered recently. Election grace isn't evidence of a live peer: a
// new leader seeds lastAck before hearing from anyone.
func (n *Node) HealthyVoters(maxSilence time.Duration) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader || !n.caught || n.commit == 0 || len(n.learners) != 0 {
		return 0
	}
	now := time.Now()
	for _, p := range n.peers {
		if p != n.cfg.ID && (n.match[p] < n.commit || now.Sub(n.lastAck[p]) >= maxSilence) {
			return 0
		}
	}
	return len(n.peers)
}

// Peers is the current configuration: every voting member.
func (n *Node) Peers() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.peers)
}

// reconfigure sets peers from the snapshot's configuration and the
// configuration entries after it.
func (n *Node) reconfigure() {
	n.peers, n.confIndex = slices.Clone(n.snapPeers), 0
	for _, e := range n.log[1:] {
		if e.Conf != nil {
			n.peers, n.confIndex = slices.Clone(e.Conf), e.Index
		}
	}
}

// peersAt is the configuration in force at index i (at or after log[0]).
func (n *Node) peersAt(i uint64) []string {
	peers := n.snapPeers
	for _, e := range n.log[1:] {
		if e.Index > i {
			break
		}
		if e.Conf != nil {
			peers = e.Conf
		}
	}
	return slices.Clone(peers)
}

func (n *Node) voter(id string) bool { return slices.Contains(n.peers, id) }

// others are the servers the leader sends to: voters and learners but
// itself.
func (n *Node) others() []string {
	var out []string
	for _, p := range n.peers {
		if p != n.cfg.ID {
			out = append(out, p)
		}
	}
	for _, p := range sorted(n.learners) {
		if !slices.Contains(out, p) && p != n.cfg.ID {
			out = append(out, p)
		}
	}
	return out
}

// track starts following a server the leader hadn't sent to.
func (n *Node) track(p string) {
	if _, ok := n.next[p]; !ok {
		n.next[p] = n.lastIndex() + 1
		n.match[p] = 0
		n.lastAck[p] = time.Now()
	}
}

// Leader is the current leader's ID as this node knows it, or "".
// Leader, IsLeader and Ready never wait for a disk write in progress.
func (n *Node) Leader() string { return n.seen.Load().leader }

func (n *Node) IsLeader() bool { return n.seen.Load().role == Leader }

// Ready is true on a leader whose FSM has caught up with everything
// committed before its term, so its state can be trusted for decisions.
func (n *Node) Ready() bool { return n.seen.Load().ready }

// ReadyTerm distinguishes two periods of leadership even when a controller
// missed the intervening election. Like Ready it takes no lock.
func (n *Node) ReadyTerm() uint64 {
	if s := n.seen.Load(); s.ready {
		return s.term
	}
	return 0
}

// CaughtUp is false from the start of a node until its FSM holds
// everything that was committed before it started: until then it's as old
// as the node's last snapshot, and nothing should be read from it. After
// that a follower is only as far behind as its leader's last calls.
func (n *Node) CaughtUp() bool { return n.seen.Load().caught }

// hear takes the first call of a leader since the start, which had
// committed up to commit.
func (n *Node) hear(commit uint64) {
	if !n.heard {
		n.heard, n.catchUp = true, commit
	}
}

// Apply appends data, waits for it to commit and be applied, and returns the
// FSM's result. Only the leader takes it. Empty data commits without
// reaching the FSM, here or on any other server: on the wire and on disk it
// reads as a leader's no-op.
func (n *Node) Apply(ctx context.Context, data []byte) (any, error) {
	return n.ApplyIf(ctx, data, nil)
}

// ApplyIf checks the fully applied prefix under the append lock. The log
// carries only the decision, so older followers replay identical writes.
// check must be a short local read and must not call back into Raft.
func (n *Node) ApplyIf(ctx context.Context, data []byte, check func() error) (any, error) {
	for {
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			return nil, ErrClosed
		}
		if n.role != Leader || n.handing {
			n.mu.Unlock()
			return nil, ErrNotLeader
		}
		if check == nil {
			break
		}
		if err := ctx.Err(); err != nil {
			n.mu.Unlock()
			return nil, err
		}
		if n.applied == n.lastIndex() {
			if err := check(); err != nil {
				n.mu.Unlock()
				return nil, err
			}
			break
		}
		if n.progress == nil {
			n.progress = make(chan struct{})
		}
		progress := n.progress
		n.mu.Unlock()
		select {
		case <-progress:
		case <-n.stop:
			return nil, ErrClosed
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Data: data}
	n.appendLocal([]Entry{e})
	ch := make(chan result, 1)
	n.waiters[e.Index] = waiter{term: e.Term, ch: ch}
	n.advanceCommit()
	n.replicateAll()
	n.mu.Unlock()
	select {
	case r := <-ch:
		if err, ok := r.val.(error); ok && r.err == nil {
			return nil, err
		}
		return r.val, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

func (n *Node) lastIndex() uint64 { return n.log[len(n.log)-1].Index }

func (n *Node) termAt(i uint64) uint64 {
	base := n.log[0].Index
	if i < base || i > n.lastIndex() {
		return 0
	}
	return n.log[i-base].Term
}

func (n *Node) resetDeadline() {
	t := n.cfg.ElectionTimeout
	n.deadline = time.Now().Add(t + rand.N(t))
}

func (n *Node) persistState() {
	if err := n.store.saveHardState(hardState{Term: n.term, VotedFor: n.votedFor}); err != nil {
		panic(fmt.Sprintf("raft: saving term and vote: %v", err))
	}
}

// appendLocal adds entries to the log in memory and leaves the disk to the
// syncer.
func (n *Node) appendLocal(entries []Entry) {
	n.log = append(n.log, entries...)
	for _, e := range entries {
		if e.Conf != nil {
			n.peers, n.confIndex = slices.Clone(e.Conf), e.Index
			if n.role == Leader {
				for _, p := range e.Conf {
					n.track(p)
				}
			}
		}
	}
	n.toSync.Signal()
}

// syncer writes the log to disk, off mu: a sync takes milliseconds on a
// good disk and can take seconds on a slow one, and with mu held for each
// a leader under load sent no heartbeats and lost its followers. What was
// appended while one write ran goes out with the next, so writers share a
// sync. A leader sends entries on while its own disk still writes them,
// and counts itself for a commit only up to stable.
func (n *Node) syncer() {
	defer n.wg.Done()
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		for !n.closed && !n.rewrite && n.stable >= n.lastIndex() {
			n.toSync.Wait()
		}
		if n.closed {
			return
		}
		last := n.lastIndex()
		start := time.Now()
		if n.rewrite {
			n.rewrite = false
			entries := slices.Clone(n.log[1:])
			n.mu.Unlock()
			err := n.store.rewriteLog(entries)
			n.mu.Lock()
			if err != nil {
				panic(fmt.Sprintf("raft: rewriting the log: %v", err))
			}
		} else {
			entries := slices.Clone(n.log[n.stable+1-n.log[0].Index:])
			n.mu.Unlock()
			err := n.store.appendLog(entries)
			n.mu.Lock()
			if err != nil {
				panic(fmt.Sprintf("raft: appending to the log: %v", err))
			}
		}
		took := time.Since(start)
		n.syncs++
		n.syncTime += took
		n.syncMax = max(n.syncMax, took)
		if n.closed {
			return
		}
		if n.rewrite {
			continue // cut again meanwhile: what's on disk isn't this log
		}
		n.stable = last
		close(n.synced)
		n.synced = make(chan struct{})
		if n.role == Leader {
			n.advanceCommit()
		}
	}
}

func (n *Node) failWaiters(err error) {
	for i, w := range n.waiters {
		w.ch <- result{err: err}
		delete(n.waiters, i)
	}
}

func (n *Node) becomeFollower(term uint64) {
	if term > n.term {
		n.term = term
		n.votedFor = ""
		n.persistState()
	}
	if n.role == Leader {
		n.cfg.Logf("raft: %s steps down in term %d", n.cfg.ID, n.term)
		n.failWaiters(ErrLeadershipLost)
	}
	if n.role != Follower {
		n.leader = ""
	}
	n.role = Follower
	n.resetDeadline()
	n.publish()
}

func (n *Node) ticker() {
	defer n.wg.Done()
	tick := time.NewTicker(n.cfg.Heartbeat / 3)
	defer tick.Stop()
	for {
		select {
		case <-n.stop:
			return
		case now := <-tick.C:
			n.mu.Lock()
			if n.closed {
				n.mu.Unlock()
				return
			}
			switch n.role {
			case Follower, Candidate:
				if now.After(n.deadline) && n.voter(n.cfg.ID) {
					n.startPreVote()
				}
			case Leader:
				if n.lostQuorum(now) {
					n.cfg.Logf("raft: %s can't reach a quorum", n.cfg.ID)
					n.becomeFollower(n.term)
				} else if now.Sub(n.lastBeat) >= n.cfg.Heartbeat {
					n.lastBeat = now
					n.replicateAll()
				}
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) lostQuorum(now time.Time) bool {
	if now.Sub(n.leaderSince) < n.cfg.ElectionTimeout {
		return false
	}
	acks := 0
	if n.voter(n.cfg.ID) {
		acks = 1
	}
	for _, p := range n.peers {
		if p != n.cfg.ID && now.Sub(n.lastAck[p]) < n.cfg.ElectionTimeout {
			acks++
		}
	}
	return acks < n.quorum()
}

// startPreVote asks the others whether they'd vote for this node in the
// next term, and starts the election only when a quorum would. Until
// then its term stays where it was: a node that was restarted, or cut off
// and is back, would otherwise come back with a higher term, and the
// leader would step down for it on its next heartbeat even though
// everyone else still follows it.
func (n *Node) startPreVote() {
	n.resetDeadline()
	n.preVotes++
	round, term := n.preVotes, n.term
	req := &VoteRequest{Term: term + 1, Candidate: n.cfg.ID, LastIndex: n.lastIndex(), LastTerm: n.termAt(n.lastIndex()), PreVote: true}
	votes := 1
	if votes >= n.quorum() {
		n.startElection(false)
		return
	}
	for _, p := range n.peers {
		if p == n.cfg.ID {
			continue
		}
		go func(peer string) {
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout)
			defer cancel()
			resp, err := n.cfg.Transport.Vote(ctx, peer, req)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.closed || n.preVotes != round || n.term != term || n.role == Leader {
				return
			}
			if !resp.Granted {
				if resp.Term > n.term {
					n.becomeFollower(resp.Term)
				}
				return
			}
			votes++
			if votes >= n.quorum() {
				n.preVotes++ // the rest of this round's answers are spent
				n.startElection(false)
			}
		}(p)
	}
}

// startElection stands in the next term. handoff is true when the leader
// asked for it.
func (n *Node) startElection(handoff bool) {
	n.role = Candidate
	n.term++
	n.votedFor = n.cfg.ID
	n.leader = ""
	n.publish()
	n.persistState()
	n.resetDeadline()
	term := n.term
	req := &VoteRequest{Term: term, Candidate: n.cfg.ID, LastIndex: n.lastIndex(), LastTerm: n.termAt(n.lastIndex()), Handoff: handoff}
	n.cfg.Logf("raft: %s starts an election for term %d", n.cfg.ID, term)
	votes := 1
	if votes >= n.quorum() {
		n.becomeLeader()
		return
	}
	for _, p := range n.peers {
		if p == n.cfg.ID {
			continue
		}
		go func(peer string) {
			ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout)
			defer cancel()
			resp, err := n.cfg.Transport.Vote(ctx, peer, req)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.closed {
				return
			}
			if resp.Term > n.term {
				n.becomeFollower(resp.Term)
				return
			}
			if n.role != Candidate || n.term != term || !resp.Granted {
				return
			}
			votes++
			if votes >= n.quorum() {
				n.becomeLeader()
			}
		}(p)
	}
}

func (n *Node) becomeLeader() {
	n.cfg.Logf("raft: %s leads term %d", n.cfg.ID, n.term)
	n.role = Leader
	n.leader = n.cfg.ID
	now := time.Now()
	n.leaderSince = now
	n.lastBeat = now
	clear(n.learners)
	clear(n.next)
	clear(n.match)
	clear(n.lastAck)
	for _, p := range n.peers {
		n.next[p] = n.lastIndex() + 1
		n.match[p] = 0
		n.lastAck[p] = now
		n.again[p] = false
	}
	noop := Entry{Index: n.lastIndex() + 1, Term: n.term}
	if n.cfg.Transition != nil {
		noop.Data = n.cfg.Transition(n.term, "leaderElected", n.cfg.ID)
	}
	n.noopIndex = noop.Index
	n.publish()
	n.appendLocal([]Entry{noop})
	n.advanceCommit()
	n.replicateAll()
}

func (n *Node) replicateAll() {
	if n.closed {
		return
	}
	for _, p := range n.others() {
		n.track(p)
		// One at a time for a peer, in a term: a call left over from a
		// term this node led before doesn't hold up this one's.
		if n.busy[p] == n.term {
			n.again[p] = true
			continue
		}
		n.busy[p] = n.term
		n.wg.Add(1)
		go n.replicate(p, n.term)
	}
}

const maxBatch = 512

// maxBatchBytes is how much data one append carries, when it's more than
// one entry.
const maxBatchBytes = 4 << 20

// maxTrail and maxTrailBytes bound what's kept in memory of a compacted
// log for the followers that were nearly there.
const (
	maxTrail      = 1024
	maxTrailBytes = 1 << 20
)

// batch is the start of entries that one append carries.
func batch(entries []Entry) []Entry {
	if len(entries) > maxBatch {
		entries = entries[:maxBatch]
	}
	size := 0
	for i, e := range entries {
		if size += len(e.Data); size > maxBatchBytes && i > 0 {
			return entries[:i]
		}
	}
	return entries
}

func (n *Node) replicate(peer string, term uint64) {
	defer n.wg.Done()
	n.mu.Lock()
	defer n.mu.Unlock()
	defer func() {
		if n.busy[peer] == term {
			delete(n.busy, peer)
		}
	}()
	for {
		if n.closed || n.role != Leader || n.term != term {
			return
		}
		n.again[peer] = false
		base := n.log[0].Index
		next := n.next[peer]
		prev := next - 1
		var entries []Entry
		var prevTerm uint64
		if next > base {
			entries, prevTerm = n.log[next-base:], n.termAt(prev)
		} else if t := n.trail; len(t) > 0 && prev >= t[0].Index && t[len(t)-1].Index == base {
			// Just behind a log that was compacted: the entries it
			// lacks are still here, and far smaller than the snapshot.
			entries, prevTerm = t[prev-t[0].Index+1:], t[prev-t[0].Index].Term
		} else {
			req := &SnapshotRequest{Term: term, Leader: n.cfg.ID, Index: base, IndexTerm: n.log[0].Term, Peers: n.snapPeers, Data: n.snapData}
			n.mu.Unlock()
			// Time for its size too, at a megabyte a second: one that
			// takes longer than the call is given is sent again for ever.
			sentAt := time.Now()
			ctx, cancel := context.WithTimeout(n.ctx, 4*n.cfg.ElectionTimeout+time.Duration(len(req.Data)>>10)*time.Millisecond)
			resp, err := n.cfg.Transport.InstallSnapshot(ctx, peer, req)
			cancel()
			n.mu.Lock()
			if err != nil || n.closed {
				return
			}
			if resp.Term > n.term {
				n.becomeFollower(resp.Term)
				return
			}
			if n.role != Leader || n.term != term {
				return
			}
			n.acked(peer, sentAt)
			n.match[peer] = max(n.match[peer], req.Index)
			n.next[peer] = n.match[peer] + 1
			continue
		}
		req := &AppendRequest{
			Term: term, Leader: n.cfg.ID, PrevIndex: prev, PrevTerm: prevTerm,
			Entries: slices.Clone(batch(entries)), Commit: n.commit, Partial: true,
		}
		size := 0
		for _, e := range req.Entries {
			size += len(e.Data)
		}
		n.mu.Unlock()
		sentAt := time.Now()
		// Time for its size, as a snapshot gets: a batch that takes longer
		// than an election timeout to send would be sent again for ever.
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout+time.Duration(size>>10)*time.Millisecond)
		resp, err := n.cfg.Transport.Append(ctx, peer, req)
		cancel()
		n.mu.Lock()
		if err != nil || n.closed {
			return
		}
		if resp.Term > n.term {
			n.becomeFollower(resp.Term)
			return
		}
		if n.role != Leader || n.term != term {
			return
		}
		n.acked(peer, sentAt)
		if resp.Success {
			// It has all of what was sent, and so much of it on disk.
			sent := prev + uint64(len(req.Entries))
			n.match[peer] = max(n.match[peer], min(sent, resp.LastIndex))
			n.next[peer] = sent + 1
			n.advanceCommit()
		} else {
			hint := resp.LastIndex + 1
			if hint < next {
				n.next[peer] = hint
			} else if next > 1 {
				n.next[peer] = next - 1
			}
			if n.next[peer] < 1 {
				n.next[peer] = 1
			}
			continue
		}
		// A follower still writing is asked again at once: it answers
		// when its disk has caught up, or after a heartbeat's time.
		if n.next[peer] > n.lastIndex() && n.match[peer]+1 >= n.next[peer] && !n.again[peer] {
			return
		}
	}
}

// acked notes that peer answered a call sent at sentAt: it had heard from
// this leader then, which is what a quorum is counted by. When the answer
// came says nothing of how long ago that was.
func (n *Node) acked(peer string, sentAt time.Time) {
	if sentAt.After(n.lastAck[peer]) {
		n.lastAck[peer] = sentAt
	}
}

func (n *Node) advanceCommit() {
	// What a quorum has on disk: of the voters' indexes in order, the
	// quorum-th from the top. Only an entry of this term commits by count.
	have := n.have[:0]
	for _, p := range n.peers {
		if p == n.cfg.ID {
			have = append(have, n.stable)
		} else {
			have = append(have, n.match[p])
		}
	}
	slices.Sort(have)
	n.have = have
	if len(have) > 0 {
		if i := have[len(have)-n.quorum()]; i > n.commit && n.termAt(i) == n.term {
			n.commit = i
			n.cond.Broadcast()
			// The followers hear of it now, not with the next heartbeat:
			// what's read from one is that much less behind.
			n.replicateAll()
		}
	}
	// A leader the committed configuration leaves out steps down.
	if n.role == Leader && !n.voter(n.cfg.ID) && n.confIndex <= n.commit {
		n.cfg.Logf("raft: %s left the configuration", n.cfg.ID)
		if w, ok := n.waiters[n.confIndex]; ok { // the change itself went through
			delete(n.waiters, n.confIndex)
			w.ch <- result{}
		}
		n.becomeFollower(n.term)
	}
}

// ErrNoHandoff means no other server took over from this leader.
var ErrNoHandoff = errors.New("raft: no server took over")

// Handoff has a leader give its place to a follower that has all of its
// log, so that stopping it leaves the cluster without a leader for a
// moment and not for an election timeout. It takes no writes meanwhile.
// It returns nil once another server stands for the next term, or when
// there was nothing to hand off (not the leader, or alone), and
// ErrNoHandoff when no follower took it before ctx ended: one that's
// behind, or runs a version from before. The node is closed after it either
// way.
func (n *Node) Handoff(ctx context.Context) error {
	n.mu.Lock()
	if n.closed || n.role != Leader || len(n.peers) < 2 || !n.voter(n.cfg.ID) {
		n.mu.Unlock()
		return nil
	}
	term := n.term
	n.handing = true
	n.replicateAll()
	defer func() {
		n.mu.Lock()
		n.handing = false
		n.mu.Unlock()
	}()
	wait := max(n.cfg.Heartbeat/10, time.Millisecond)
	// Whoever has everything, on disk, and answered last.
	var target string
	for {
		if n.closed || n.role != Leader || n.term != term {
			n.mu.Unlock()
			return nil
		}
		last := n.lastIndex()
		if n.commit == last {
			for _, p := range n.peers {
				if p != n.cfg.ID && n.match[p] == last && (target == "" || n.lastAck[p].After(n.lastAck[target])) {
					target = p
				}
			}
		}
		if target != "" {
			break
		}
		n.mu.Unlock()
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: none has the whole log", ErrNoHandoff)
		case <-time.After(wait):
		}
		n.mu.Lock()
	}
	last := n.lastIndex()
	req := &AppendRequest{Term: term, Leader: n.cfg.ID, PrevIndex: last, PrevTerm: n.termAt(last), Commit: n.commit, Handoff: true}
	n.mu.Unlock()
	cctx, cancel := context.WithTimeout(ctx, n.cfg.ElectionTimeout)
	resp, err := n.cfg.Transport.Append(cctx, target, req)
	cancel()
	if err != nil {
		return fmt.Errorf("%w: %s: %v", ErrNoHandoff, target, err)
	}
	if !resp.Handoff {
		return fmt.Errorf("%w: %s didn't take it", ErrNoHandoff, target)
	}
	n.cfg.Logf("raft: %s hands over to %s", n.cfg.ID, target)
	// Its call for votes ends this term here. Stopping before it comes
	// would take a vote from it, the one it needs in a cluster of two.
	for {
		n.mu.Lock()
		done := n.closed || n.role != Leader || n.term != term
		n.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

// AddVoter makes id a voting member. It first replicates to id as a
// learner until it has caught up, then commits the new configuration.
// Only the leader takes it, one change at a time.
func (n *Node) AddVoter(ctx context.Context, id string) error {
	n.mu.Lock()
	if err := n.canChange(); err != nil {
		n.mu.Unlock()
		return err
	}
	if n.voter(id) {
		n.mu.Unlock()
		return nil
	}
	n.learners[id] = true
	delete(n.next, id) // anything known of id is from before
	delete(n.match, id)
	n.track(id)
	n.replicateAll()
	term := n.term
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		delete(n.learners, id)
		n.mu.Unlock()
	}()
	// Caught up: it has answered, and is within a batch of the leader's
	// log and past its snapshot.
	for {
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			return ErrClosed
		}
		if n.role != Leader || n.term != term {
			n.mu.Unlock()
			return ErrLeadershipLost
		}
		caught := n.match[id] > 0 && n.match[id]+maxBatch >= n.lastIndex() && n.match[id] >= n.log[0].Index
		if !caught {
			n.replicateAll()
		}
		n.mu.Unlock()
		if caught {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("raft: %s didn't catch up: %w", id, ctx.Err())
		case <-time.After(n.cfg.Heartbeat):
		}
	}
	return n.changeConf(ctx, id, true)
}

// RemoveVoter takes id out of the configuration. A leader removing itself
// steps down once that commits.
func (n *Node) RemoveVoter(ctx context.Context, id string) error {
	return n.changeConf(ctx, id, false)
}

// canChange is nil when the leader may start a membership change: it has
// committed an entry of its own term and no change is pending.
func (n *Node) canChange() error {
	switch {
	case n.closed:
		return ErrClosed
	case n.role != Leader || n.handing:
		return ErrNotLeader
	case n.commit < n.noopIndex || n.confIndex > n.commit:
		return ErrChanging
	}
	return nil
}

func (n *Node) changeConf(ctx context.Context, id string, add bool) error {
	n.mu.Lock()
	if err := n.canChange(); err != nil {
		n.mu.Unlock()
		return err
	}
	peers := slices.Clone(n.peers)
	change := "voterRemoved"
	if add {
		peers = append(peers, id)
		change = "voterAdded"
	} else {
		peers = slices.DeleteFunc(peers, func(p string) bool { return p == id })
	}
	slices.Sort(peers)
	peers = slices.Compact(peers)
	cur := slices.Sorted(slices.Values(n.peers))
	if slices.Equal(peers, cur) {
		n.mu.Unlock()
		return nil
	}
	if len(peers) == 0 {
		n.mu.Unlock()
		return errors.New("raft: can't remove the last server")
	}
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Conf: peers}
	if n.cfg.Transition != nil {
		e.Data = n.cfg.Transition(n.term, change, id)
	}
	n.appendLocal([]Entry{e})
	ch := make(chan result, 1)
	n.waiters[e.Index] = waiter{term: e.Term, ch: ch}
	n.cfg.Logf("raft: %s proposes servers %v", n.cfg.ID, peers)
	n.advanceCommit()
	n.replicateAll()
	n.mu.Unlock()
	select {
	case r := <-ch:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// HandleVote answers a candidate.
func (n *Node) HandleVote(req *VoteRequest) *VoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed { // a closed node writes nothing: another may have its directory
		return &VoteResponse{Term: n.term}
	}
	now := time.Now()
	// Leader stickiness: while a leader is heard from, a candidate (often one
	// coming back from a partition with a high term) can't unseat it.
	if !req.Handoff && req.Candidate != n.leader && (n.role == Leader || (n.leader != "" && now.Sub(n.lastContact) < n.cfg.ElectionTimeout)) {
		return &VoteResponse{Term: n.term}
	}
	if req.Term < n.term {
		return &VoteResponse{Term: n.term}
	}
	if req.PreVote {
		// Would grant, changing nothing: no term, no vote, no deadline.
		lastTerm := n.termAt(n.lastIndex())
		upToDate := req.LastTerm > lastTerm || (req.LastTerm == lastTerm && req.LastIndex >= n.lastIndex())
		return &VoteResponse{Term: n.term, Granted: upToDate && (req.Term > n.term || n.votedFor == "" || n.votedFor == req.Candidate)}
	}
	if req.Term > n.term {
		n.becomeFollower(req.Term)
	}
	lastTerm := n.termAt(n.lastIndex())
	upToDate := req.LastTerm > lastTerm || (req.LastTerm == lastTerm && req.LastIndex >= n.lastIndex())
	if (n.votedFor == "" || n.votedFor == req.Candidate) && upToDate {
		n.votedFor = req.Candidate
		n.persistState()
		n.resetDeadline()
		return &VoteResponse{Term: n.term, Granted: true}
	}
	return &VoteResponse{Term: n.term}
}

// HandleAppend takes entries or a heartbeat from the leader.
func (n *Node) HandleAppend(req *AppendRequest) *AppendResponse {
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Term < n.term || n.closed {
		return &AppendResponse{Term: n.term, LastIndex: n.lastIndex()}
	}
	if req.Term > n.term || n.role != Follower {
		n.becomeFollower(req.Term)
	}
	n.leader = req.Leader
	n.hear(req.Commit)
	n.publish()
	n.lastContact = time.Now()
	n.resetDeadline()
	base := n.log[0].Index
	if req.PrevIndex > n.lastIndex() {
		return &AppendResponse{Term: n.term, LastIndex: n.lastIndex()}
	}
	if req.PrevIndex >= base && n.termAt(req.PrevIndex) != req.PrevTerm {
		// Everything this log has of that term goes: the leader tries
		// next from where the term began, not one entry further back for
		// each call.
		i, t := req.PrevIndex, n.termAt(req.PrevIndex)
		for i > base+1 && n.termAt(i-1) == t {
			i--
		}
		return &AppendResponse{Term: n.term, LastIndex: i - 1}
	}
	var fresh []Entry
	truncated := false
	for i, e := range req.Entries {
		if e.Index <= base {
			continue
		}
		if e.Index <= n.lastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			n.log = n.log[:e.Index-base]
			n.stable = min(n.stable, e.Index-1)
			truncated = true
		}
		fresh = req.Entries[i:]
		break
	}
	if truncated {
		n.log = append(n.log, fresh...)
		n.rewrite = true
		n.toSync.Signal()
		n.reconfigure()
	} else if len(fresh) > 0 {
		n.appendLocal(fresh)
	}
	last := req.PrevIndex + uint64(len(req.Entries))
	if c := min(req.Commit, last); c > n.commit {
		n.commit = c
		n.cond.Broadcast()
	}
	// Nothing is acknowledged before it's on disk. mu is let go for the
	// wait; a leader that takes a part answer gets one after a
	// heartbeat's time, which tells it this server is there.
	var bound <-chan time.Time
	for late := false; n.stable < last && !late && !n.closed && n.term == req.Term; {
		if req.Partial && bound == nil {
			t := time.NewTimer(n.cfg.Heartbeat)
			defer t.Stop()
			bound = t.C
		}
		synced := n.synced
		n.mu.Unlock()
		select {
		case <-synced:
		case <-bound:
			late = true
		case <-n.stop:
		}
		n.mu.Lock()
	}
	if n.closed || n.term != req.Term || (n.stable < last && !req.Partial) {
		return &AppendResponse{Term: n.term, LastIndex: min(n.stable, n.lastIndex())}
	}
	resp := &AppendResponse{Term: n.term, Success: true, LastIndex: n.stable}
	// The leader is stopping and this log is all of its: stand now, and
	// the cluster waits out no election timeout without a leader.
	if req.Handoff && n.role == Follower && n.stable == n.lastIndex() && n.lastIndex() == last && n.voter(n.cfg.ID) {
		n.cfg.Logf("raft: %s takes over from %s", n.cfg.ID, req.Leader)
		resp.Handoff = true
		n.startElection(true)
	}
	return resp
}

// HandleSnapshot replaces this node's state with the leader's snapshot.
func (n *Node) HandleSnapshot(req *SnapshotRequest) (*SnapshotResponse, error) {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil, ErrClosed
	}
	if req.Term < n.term {
		defer n.mu.Unlock()
		return &SnapshotResponse{Term: n.term}, nil
	}
	if req.Term > n.term || n.role != Follower {
		n.becomeFollower(req.Term)
	}
	n.leader = req.Leader
	n.hear(req.Index)
	n.publish()
	n.lastContact = time.Now()
	n.resetDeadline()
	n.mu.Unlock()

	n.applyMu.Lock()
	defer n.applyMu.Unlock()
	n.snapMu.Lock()
	defer n.snapMu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, ErrClosed
	}
	if req.Term < n.term { // the term moved on while this waited
		return &SnapshotResponse{Term: n.term}, nil
	}
	if req.Index <= n.applied || req.Index <= n.log[0].Index {
		return &SnapshotResponse{Term: n.term}, nil
	}
	if err := n.cfg.FSM.Restore(req.Data); err != nil {
		return nil, fmt.Errorf("raft: restore: %w", err)
	}
	peers := req.Peers
	if len(peers) == 0 {
		peers = n.peersAt(req.Index)
	}
	if err := n.store.saveSnapshot(snapshot{Index: req.Index, Term: req.IndexTerm, Peers: peers, Data: req.Data}); err != nil {
		panic(fmt.Sprintf("raft: saving the snapshot: %v", err))
	}
	keep := []Entry{{Index: req.Index, Term: req.IndexTerm}}
	if req.Index <= n.lastIndex() && n.termAt(req.Index) == req.IndexTerm {
		keep = append(keep, n.log[req.Index-n.log[0].Index+1:]...)
	}
	// The snapshot covers everything up to its index; of what's kept
	// after it, the disk holds what it held.
	if len(keep) > 1 {
		n.stable = max(n.stable, req.Index)
	} else {
		n.stable = req.Index
	}
	n.log = keep
	n.trail = nil
	n.snapPeers = peers
	n.reconfigure()
	n.rewrite = true
	n.toSync.Signal()
	n.snapData = req.Data
	n.applied = req.Index
	n.publish()
	n.commit = max(n.commit, req.Index)
	n.resetDeadline()
	return &SnapshotResponse{Term: n.term}, nil
}

func (n *Node) applier() {
	defer n.wg.Done()
	for {
		n.mu.Lock()
		for !n.closed && n.applied >= n.commit {
			n.cond.Wait()
		}
		closed := n.closed
		n.mu.Unlock()
		if closed {
			return
		}
		n.applyMu.Lock()
		n.mu.Lock()
		var batch []Entry
		if n.applied < n.commit {
			base := n.log[0].Index
			batch = append(batch, n.log[n.applied+1-base:n.commit+1-base]...)
		}
		n.mu.Unlock()
		for _, e := range batch {
			var val any
			if len(e.Data) > 0 {
				val = n.cfg.FSM.Apply(e.Index, e.Data)
			}
			n.mu.Lock()
			n.applied = e.Index
			n.publish()
			if w, ok := n.waiters[e.Index]; ok {
				delete(n.waiters, e.Index)
				if w.term == e.Term {
					w.ch <- result{val: val}
				} else {
					w.ch <- result{err: ErrLeadershipLost}
				}
			}
			n.mu.Unlock()
		}
		n.maybeSnapshot()
		n.applyMu.Unlock()
	}
}

// maybeSnapshot runs with applyMu held, so the FSM matches n.applied. It
// takes the snapshot and leaves the disk to compact: the applier goes on
// while a slow disk writes it.
func (n *Node) maybeSnapshot() {
	n.mu.Lock()
	idx := n.applied
	due := idx-n.log[0].Index >= n.cfg.SnapshotEvery && !n.compacting && !n.closed
	n.mu.Unlock()
	if !due {
		return
	}
	data, err := n.cfg.FSM.Snapshot()
	if err != nil {
		n.cfg.Logf("raft: snapshot: %v", err)
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if idx <= n.log[0].Index || n.closed {
		return
	}
	n.compacting = true
	n.wg.Add(1)
	go n.compact(snapshot{Index: idx, Term: n.termAt(idx), Peers: n.peersAt(idx), Data: data})
}

// compact writes snap and cuts the log up to it. Nothing applied is ever
// cut from the log by an append, and snapMu keeps the log's start where it
// is, so the entries after snap are still where they were.
func (n *Node) compact(snap snapshot) {
	defer n.wg.Done()
	n.snapMu.Lock()
	defer n.snapMu.Unlock()
	n.mu.Lock()
	base := n.log[0].Index
	n.mu.Unlock()
	if snap.Index > base { // or the leader sent a later one meanwhile
		if err := n.store.saveSnapshot(snap); err != nil {
			panic(fmt.Sprintf("raft: saving the snapshot: %v", err))
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.compacting = false
	if snap.Index <= base {
		return
	}
	// The end of what's cut stays in memory. A follower that was a few
	// entries behind, as the slower ones are whenever writes are coming,
	// gets those and not the whole snapshot.
	cut := n.log[:snap.Index-base+1]
	if t := n.trail; len(t) > 0 && t[len(t)-1].Index == base {
		cut = append(t[:len(t):len(t)], cut[1:]...) // and of the time before
	}
	from, size := len(cut)-1, 0
	for from > 0 && len(cut)-from < maxTrail {
		if size += len(cut[from].Data); size > maxTrailBytes {
			break
		}
		from--
	}
	n.trail = slices.Clone(cut[from:])
	n.log = append([]Entry{{Index: snap.Index, Term: snap.Term}}, n.log[snap.Index-base+1:]...)
	n.snapPeers = snap.Peers
	n.stable = max(n.stable, snap.Index)
	n.rewrite = true
	n.toSync.Signal()
	n.snapData = snap.Data
	n.cfg.Logf("raft: %s compacted the log at %d", n.cfg.ID, snap.Index)

}
