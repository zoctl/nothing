package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The tests leave the disk's sync out (see noSync) and use cluster.slow and
// cluster.block for a disk that takes its time; the benchmarks and
// TestTornLogTail sync for real.
func TestMain(m *testing.M) {
	noSync.Store(true)
	os.Exit(m.Run())
}

func realDisk(t testing.TB) {
	noSync.Store(false)
	t.Cleanup(func() { noSync.Store(true) })
}

type listFSM struct {
	mu    sync.Mutex
	items []string
}

// forget, in benchmarks, has the state machines keep nothing: a list that
// grows for ever would be what's measured.
var forget atomic.Bool

func (f *listFSM) Apply(_ uint64, data []byte) any {
	f.mu.Lock()
	defer f.mu.Unlock()
	if forget.Load() {
		return 0
	}
	f.items = append(f.items, string(data))
	return len(f.items)
}

func (f *listFSM) Snapshot() ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return json.Marshal(f.items)
}

func (f *listFSM) Restore(data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.items = nil
	return json.Unmarshal(data, &f.items)
}

func (f *listFSM) list() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.items)
}

// net is an in-memory transport where links can be cut.
type net struct {
	mu    sync.Mutex
	nodes map[string]*Node
	down  map[string]bool // a node cut off from everyone
	deaf  map[string]bool // a node nobody reaches, whose own calls go out and are answered
	old   map[string]bool // a node of a version before Handoff: it never sees the field
	snaps atomic.Int64    // snapshots sent
	bytes atomic.Int64    // the largest append sent, in bytes of data
	// given is the time the last append with data had, and its size.
	given, givenFor atomic.Int64
}

type link struct {
	net  *net
	from string
}

var errCut = errors.New("unreachable")

func (l link) peer(to string) (*Node, error) {
	l.net.mu.Lock()
	defer l.net.mu.Unlock()
	n := l.net.nodes[to]
	if n == nil || l.net.down[to] || l.net.down[l.from] || l.net.deaf[to] {
		return nil, errCut
	}
	return n, nil
}

// call runs an RPC on n and gives up on it when ctx does, as a network
// call would: the server goes on with it, and its answer is lost. So is the
// answer of a server cut off or stopped meanwhile.
func call[T any](ctx context.Context, l link, to string, f func(n *Node) (T, error)) (T, error) {
	var none T
	n, err := l.peer(to)
	if err != nil {
		return none, err
	}
	type answer struct {
		v   T
		err error
	}
	ch := make(chan answer, 1)
	go func() {
		v, err := f(n)
		ch <- answer{v, err}
	}()
	select {
	case a := <-ch:
		if l.gone(to, n) {
			return none, errCut
		}
		return a.v, a.err
	case <-ctx.Done():
		return none, ctx.Err()
	}
}

// wire is v as the other end reads it: through JSON, as the HTTP transport
// sends it, so the two ends share no memory and what JSON drops is dropped.
func wire[T any](v *T, err error) (*T, error) {
	if err != nil || v == nil {
		return v, err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	out := new(T)
	return out, json.Unmarshal(b, out)
}

// before is true for a node that runs a version from before Handoff.
func (l link) before(to string) bool {
	l.net.mu.Lock()
	defer l.net.mu.Unlock()
	return l.net.old[to]
}

func (l link) Vote(ctx context.Context, to string, req *VoteRequest) (*VoteResponse, error) {
	req, _ = wire(req, nil)
	if l.before(to) {
		req.Handoff = false
	}
	return call(ctx, l, to, func(n *Node) (*VoteResponse, error) { return wire(n.HandleVote(req), nil) })
}

// gone is true when n was cut off or stopped while it answered: the answer
// is lost.
func (l link) gone(to string, n *Node) bool {
	now, err := l.peer(to)
	return err != nil || now != n
}

func (l link) Append(ctx context.Context, to string, req *AppendRequest) (*AppendResponse, error) {
	req, _ = wire(req, nil)
	if l.before(to) {
		req.Handoff = false
	}
	var size int64
	for _, e := range req.Entries {
		size += int64(len(e.Data))
	}
	if d, ok := ctx.Deadline(); ok && size > 0 {
		l.net.given.Store(int64(time.Until(d)))
		l.net.givenFor.Store(size)
	}
	for {
		was := l.net.bytes.Load()
		if size <= was || l.net.bytes.CompareAndSwap(was, size) {
			break
		}
	}
	return call(ctx, l, to, func(n *Node) (*AppendResponse, error) { return wire(n.HandleAppend(req), nil) })
}

func (l link) InstallSnapshot(ctx context.Context, to string, req *SnapshotRequest) (*SnapshotResponse, error) {
	req, _ = wire(req, nil)
	l.net.snaps.Add(1)
	return call(ctx, l, to, func(n *Node) (*SnapshotResponse, error) { return wire(n.HandleSnapshot(req)) })
}

type cluster struct {
	t              testing.TB
	net            *net
	ids            []string
	dirs           map[string]string
	fsms           map[string]*listFSM
	every          uint64
	peers          []string          // Config.Peers when not c.ids
	gates          map[string]func() // what lets a blocked disk go, see block
	beat, election time.Duration
	logf           func(string, ...any) // what the nodes started from here on log to
}

func newCluster(t testing.TB, size int, every uint64) *cluster {
	t.Helper()
	return newTimedCluster(t, size, every, 10*time.Millisecond, 80*time.Millisecond)
}

// newBigCluster is for a test that writes megabytes. Under -race a loop
// over that much is slow and is rarely stopped for another goroutine: on
// two CPUs nothing else ran for 80ms at a time, tickers included, and a
// leader with newCluster's election timeout stepped down mid-test.
func newBigCluster(t testing.TB, size int, every uint64) *cluster {
	t.Helper()
	return newTimedCluster(t, size, every, 20*time.Millisecond, time.Second)
}

// newTimedCluster is a cluster with its own heartbeat and election timeout.
func newTimedCluster(t testing.TB, size int, every uint64, beat, election time.Duration) *cluster {
	t.Helper()
	c := &cluster{t: t, net: &net{nodes: map[string]*Node{}, down: map[string]bool{}, old: map[string]bool{}}, dirs: map[string]string{}, fsms: map[string]*listFSM{}, every: every, gates: map[string]func(){}, beat: beat, election: election}
	root := t.TempDir()
	for i := range size {
		id := fmt.Sprintf("n%d", i+1)
		c.ids = append(c.ids, id)
		c.dirs[id] = filepath.Join(root, id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *cluster) start(id string) {
	c.t.Helper()
	fsm := &listFSM{}
	n, err := New(Config{
		ID: id, Peers: c.peersFor(), Dir: c.dirs[id], FSM: fsm,
		Transport: link{net: c.net, from: id},
		Heartbeat: c.beat, ElectionTimeout: c.election,
		SnapshotEvery: c.every, Logf: c.logf,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.net.mu.Lock()
	c.net.nodes[id] = n
	c.fsms[id] = fsm
	c.net.mu.Unlock()
}

// stop is a power cut: id answers nobody from here on, and what its disk
// was still writing, or waiting to write, is lost.
func (c *cluster) stop(id string) {
	c.net.mu.Lock()
	n := c.net.nodes[id]
	delete(c.net.nodes, id)
	c.net.mu.Unlock()
	if n != nil {
		n.store.gone.Store(true)
		if release := c.gates[id]; release != nil {
			release()
		}
		n.Close()
	}
}

func (c *cluster) node(id string) *Node {
	c.net.mu.Lock()
	defer c.net.mu.Unlock()
	return c.net.nodes[id]
}

func (c *cluster) cut(id string, down bool) {
	c.net.mu.Lock()
	c.net.down[id] = down
	c.net.mu.Unlock()
}

// leader waits for exactly one reachable leader among the given nodes.
func (c *cluster) leader(among ...string) string {
	c.t.Helper()
	if len(among) == 0 {
		among = c.ids
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []string
		for _, id := range among {
			if n := c.node(id); n != nil && n.Ready() {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("no single leader among %v", among)
	return ""
}

func (c *cluster) apply(id, s string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := c.node(id).Apply(ctx, []byte(s)); err != nil {
		c.t.Fatalf("apply %q on %s: %v", short([]string{s})[0], id, err)
	}
}

// waitCompacted waits for id's first snapshot: it's written behind the
// applier's back.
func (c *cluster) waitCompacted(id string) { c.t.Helper(); c.waitCompactedTo(id, 1) }

// waitCompactedTo waits for id's log to be cut at index or after it.
func (c *cluster) waitCompactedTo(id string, index uint64) {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for c.node(id).Status().Snapshot < index {
		if time.Now().After(deadline) {
			c.t.Fatalf("%s never compacted: %+v", id, c.node(id).Status())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (c *cluster) waitItems(id string, want []string) {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Equal(c.fsms[id].list(), want) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("%s has %v, want %v", id, short(c.fsms[id].list()), short(want))
}

// short is items with the long ones cut, for a message.
func short(items []string) []string {
	out := make([]string, len(items))
	for i, s := range items {
		if out[i] = s; len(s) > 40 {
			out[i] = fmt.Sprintf("%s...(%d)", s[:40], len(s))
		}
	}
	return out
}

func TestReplicates(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	var want []string
	for i := range 20 {
		s := fmt.Sprint(i)
		want = append(want, s)
		c.apply(l, s)
	}
	for _, id := range c.ids {
		c.waitItems(id, want)
	}
	for _, id := range c.ids {
		if id != l {
			if _, err := c.node(id).Apply(context.Background(), []byte("x")); !errors.Is(err, ErrNotLeader) {
				t.Errorf("apply on follower %s: %v, want ErrNotLeader", id, err)
			}
		}
	}
}

// Asking who leads never waits for mu, which a log sync holds for as long
// as the disk takes.
func TestLeaderWhileMuHeld(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	for _, id := range c.ids {
		n := c.node(id)
		n.mu.Lock()
		done := make(chan [3]any, 1)
		go func() { done <- [3]any{n.IsLeader(), n.Leader(), n.Ready()} }()
		select {
		case got := <-done:
			if want := [3]any{id == l, l, id == l}; got != want {
				t.Errorf("%s: IsLeader, Leader, Ready = %v, want %v", id, got, want)
			}
		case <-time.After(time.Second):
			t.Errorf("%s: asking who leads waited for mu", id)
		}
		n.mu.Unlock()
	}
}

func TestTwoVoterPartition(t *testing.T) {
	c := newCluster(t, 5, 0)
	old := c.leader()
	c.apply(old, "before")
	var majority []string
	for _, id := range c.ids {
		if id != old {
			majority = append(majority, id)
		}
	}
	// Split the current leader and another voter off from the majority.
	c.cut(old, true)
	c.cut(majority[3], true)
	c.apply(c.leader(majority[:3]...), "during")
	c.cut(old, false)
	c.cut(majority[3], false)
	for _, id := range c.ids {
		c.waitItems(id, []string{"before", "during"})
	}
}

func TestFailover(t *testing.T) {
	c := newCluster(t, 3, 0)
	old := c.leader()
	c.apply(old, "a")
	c.cut(old, true)
	var rest []string
	for _, id := range c.ids {
		if id != old {
			rest = append(rest, id)
		}
	}
	l := c.leader(rest...)
	c.apply(l, "b")
	// The cut-off leader notices it lost its quorum and stops leading.
	deadline := time.Now().Add(2 * time.Second)
	for c.node(old).IsLeader() {
		if time.Now().After(deadline) {
			t.Fatal("old leader still leads without a quorum")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := c.node(old).Apply(context.Background(), []byte("lost")); err == nil {
		t.Fatal("cut-off node took a write")
	}
	c.cut(old, false)
	c.apply(c.leader(), "c")
	for _, id := range c.ids {
		c.waitItems(id, []string{"a", "b", "c"})
	}
}

// A follower that was cut off (or restarted) long enough to want an
// election comes back without unseating the leader everyone else follows.
func TestReturningFollowerKeepsLeader(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "a")
	term := c.node(l).Status().Term
	var f string
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	c.cut(f, true)
	time.Sleep(10 * 80 * time.Millisecond) // several election timeouts
	if got := c.node(f).Status().Term; got != term {
		t.Fatalf("cut-off follower moved to term %d, the leader's is %d", got, term)
	}
	c.cut(f, false)
	c.apply(l, "b")
	c.waitItems(f, []string{"a", "b"})
	time.Sleep(5 * 80 * time.Millisecond)
	if !c.node(l).IsLeader() || c.node(l).Status().Term != term {
		t.Fatalf("leader %s lost its term %d: %+v", l, term, c.node(l).Status())
	}
}

func TestRestartKeepsState(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "a")
	c.apply(l, "b")
	for _, id := range c.ids {
		c.waitItems(id, []string{"a", "b"})
	}
	for _, id := range c.ids {
		c.stop(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	l = c.leader()
	c.apply(l, "c")
	for _, id := range c.ids {
		c.waitItems(id, []string{"a", "b", "c"})
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	c := newBigCluster(t, 3, 5)
	l := c.leader()
	var lagging string
	for _, id := range c.ids {
		if id != l {
			lagging = id
			break
		}
	}
	c.stop(lagging)
	// More than the leader keeps of a log it cut (maxTrailBytes).
	pad := strings.Repeat("x", 64<<10)
	var want []string
	for i := range 30 {
		s := fmt.Sprint(i) + pad
		want = append(want, s)
		c.apply(l, s)
		// Each snapshot is waited for: one still being written when the
		// last entry is applied is the last there is, and with only the
		// first few entries cut the leader has the rest to send as they
		// are. This way the log ends within 5 entries of its start, and
		// what's kept of the cut part is a megabyte, 16 of these.
		if last := c.node(l).Status().LastIndex; last > 4 {
			c.waitCompactedTo(l, last-4)
		}
	}
	c.start(lagging)
	c.waitItems(lagging, want)
	if c.net.snaps.Load() == 0 {
		t.Fatal("it caught up without a snapshot: this tests none")
	}
	// And the compacted state survives a restart.
	c.stop(lagging)
	c.start(lagging)
	c.waitItems(lagging, want)
}

func TestSingleNode(t *testing.T) {
	c := newCluster(t, 1, 0)
	l := c.leader()
	c.apply(l, "only")
	c.waitItems(l, []string{"only"})
}

func TestTornLogTail(t *testing.T) {
	realDisk(t)
	dir := t.TempDir()
	st, err := openStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.loadLog(); err != nil {
		t.Fatal(err)
	}
	if err := st.appendLog([]Entry{{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 1, Data: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	rec, _ := encodeEntry(Entry{Index: 3, Term: 1, Data: []byte("c")})
	st.log.Write(rec[:len(rec)-3])
	st.close()
	st, _ = openStorage(dir)
	got, err := st.loadLog()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("loaded %d entries, want the 2 intact ones", len(got))
	}
	st.appendLog([]Entry{{Index: 3, Term: 2, Data: []byte("d")}})
	st.close()
	st, _ = openStorage(dir)
	got, _ = st.loadLog()
	st.close()
	if len(got) != 3 || string(got[2].Data) != "d" {
		t.Fatalf("after append: %+v", got)
	}
}

func (c *cluster) peersFor() []string {
	if c.peers != nil {
		return c.peers
	}
	return c.ids
}

// join starts a server that isn't in the configuration yet.
func (c *cluster) join(id string) {
	c.t.Helper()
	c.peers = slices.Clone(c.ids)
	c.ids = append(c.ids, id)
	c.dirs[id] = filepath.Join(c.t.TempDir(), id)
	c.start(id)
}

func (c *cluster) waitPeers(id string, want ...string) {
	c.t.Helper()
	slices.Sort(want)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if n := c.node(id); n != nil && slices.Equal(n.Peers(), want) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("%s has peers %v, want %v", id, c.node(id).Peers(), want)
}

func TestMembership(t *testing.T) {
	c := newCluster(t, 3, 4)
	l := c.leader()
	var want []string
	for i := range 10 {
		want = append(want, fmt.Sprint(i))
		c.apply(l, want[i])
	}
	// A new server waits: it isn't a voter, so it never stands.
	c.join("n4")
	time.Sleep(300 * time.Millisecond)
	if c.node("n4").Status().Role != "follower" || c.node("n4").Status().Term != 0 {
		t.Fatalf("joining server: %+v", c.node("n4").Status())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.node(l).AddVoter(ctx, "n4"); err != nil {
		t.Fatal(err)
	}
	c.waitItems("n4", want)
	for _, id := range c.ids {
		c.waitPeers(id, "n1", "n2", "n3", "n4")
	}
	if err := c.node(l).AddVoter(ctx, "n4"); err != nil {
		t.Fatalf("adding a voter again: %v", err)
	}

	// The leader removes itself and steps down; the rest go on.
	if err := c.node(l).RemoveVoter(ctx, l); err != nil {
		t.Fatal(err)
	}
	var rest []string
	for _, id := range c.ids {
		if id != l {
			rest = append(rest, id)
		}
	}
	for _, id := range rest {
		c.waitPeers(id, rest...)
	}
	c.stop(l)
	l2 := c.leader(rest...)
	c.apply(l2, "after")
	want = append(want, "after")

	// A dead server comes out with the other two up.
	var dead string
	for _, id := range rest {
		if id != l2 {
			dead = id
			break
		}
	}
	c.stop(dead)
	if err := c.node(l2).RemoveVoter(ctx, dead); err != nil {
		t.Fatal(err)
	}
	var two []string
	for _, id := range rest {
		if id != dead {
			two = append(two, id)
		}
	}
	for i := range 10 {
		c.apply(l2, fmt.Sprint("more", i))
		want = append(want, fmt.Sprint("more", i))
	}
	// The configuration survives restarts and compaction.
	for _, id := range two {
		c.stop(id)
	}
	for _, id := range two {
		c.start(id)
	}
	for _, id := range two {
		c.waitPeers(id, two...)
		c.waitItems(id, want)
	}
	c.apply(c.leader(two...), "end")
	if err := c.node(c.leader(two...)).RemoveVoter(ctx, "n9"); err != nil {
		t.Fatalf("removing a server that isn't one: %v", err)
	}
}
