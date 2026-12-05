package raft

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// slow makes every write to id's disk take d, and counts them.
func (c *cluster) slow(id string, d time.Duration) *atomic.Int64 {
	var syncs atomic.Int64
	f := func() { syncs.Add(1); time.Sleep(d) }
	c.node(id).store.delay.Store(&f)
	return &syncs
}

// block holds every write to id's disk until the returned func is called,
// or id is stopped.
func (c *cluster) block(id string) (release func()) {
	gate := make(chan struct{})
	f := func() { <-gate }
	c.node(id).store.delay.Store(&f)
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	c.t.Cleanup(release)
	c.gates[id] = release
	return release
}

func (c *cluster) others(id string) []string {
	var out []string
	for _, o := range c.ids {
		if o != id {
			out = append(out, o)
		}
	}
	return out
}

// Many writers at once: each write used to sync the log with mu held, the
// ticker waited behind all of them, no heartbeat went out and the
// followers chose another leader.
func TestLeaderKeepsLeadingUnderLoad(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "first")
	term := c.node(l).Status().Term
	syncs := c.slow(l, 5*time.Millisecond)
	for _, id := range c.others(l) {
		c.slow(id, 5*time.Millisecond)
	}
	const writers, each = 100, 3
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				_, err := c.node(l).Apply(ctx, []byte(fmt.Sprint(w, "/", i)))
				cancel()
				if err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if st := c.node(l).Status(); st.Role != "leader" || st.Term != term {
		t.Fatalf("the leader of term %d is now %+v", term, st)
	}
	if n := syncs.Load(); n > writers*each/2 {
		t.Errorf("%d syncs for %d writes: writers don't share them", n, writers*each)
	}
	for _, id := range c.ids {
		if got := len(c.fsms[id].list()); id == l && got != 1+writers*each {
			t.Errorf("%s applied %d", id, got)
		}
	}
}

// A leader whose disk takes several election timeouts for a write goes on
// leading: its heartbeats don't wait for the disk, and writes commit on the
// followers' disks.
func TestLeaderWithASlowDisk(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "first")
	term := c.node(l).Status().Term
	c.slow(l, 400*time.Millisecond)
	start := time.Now()
	for i := range 5 {
		c.apply(l, fmt.Sprint(i))
	}
	if took := time.Since(start); took > 300*time.Millisecond {
		t.Errorf("5 writes took %v: they waited for the leader's disk", took)
	}
	time.Sleep(500 * time.Millisecond)
	if st := c.node(l).Status(); st.Role != "leader" || st.Term != term {
		t.Fatalf("the leader of term %d is now %+v", term, st)
	}
}

// A follower whose disk is slow still counts as there, and the others
// carry the writes.
func TestFollowerWithASlowDisk(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "first")
	slow := c.others(l)[0]
	c.slow(slow, 400*time.Millisecond)
	start := time.Now()
	for i := range 5 {
		c.apply(l, fmt.Sprint(i))
		time.Sleep(60 * time.Millisecond)
		if d := c.node(l).Silent()[slow]; d >= 80*time.Millisecond {
			t.Fatalf("the follower with the slow disk counts as silent for %v", d)
		}
	}
	if took := time.Since(start); took > 600*time.Millisecond {
		t.Errorf("5 writes took %v: they waited for the slow follower", took)
	}
	c.waitItems(slow, []string{"first", "0", "1", "2", "3", "4"})
}

// What a follower holds only in memory commits nothing: with the other
// follower gone and this one's disk stuck, a write waits.
func TestNothingCommitsOffDisk(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "first")
	stuck, gone := c.others(l)[0], c.others(l)[1]
	c.cut(gone, true)
	release := c.block(stuck)
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := c.node(l).Apply(ctx, []byte("second"))
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("a write came back with one disk of three holding it: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	// The follower has it, in memory, and the leader knows it's there.
	if st := c.node(stuck).Status(); st.LastIndex != c.node(l).Status().LastIndex {
		t.Errorf("the stuck follower's log ends at %d, the leader's at %d", st.LastIndex, c.node(l).Status().LastIndex)
	}
	if st := c.node(l).Status(); st.Role != "leader" || st.Commit == st.LastIndex {
		t.Fatalf("leader: %+v", st)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c.waitItems(stuck, []string{"first", "second"})
}

// Nor does what the leader itself holds only in memory count for it.
func TestLeaderCountsItselfOnceOnDisk(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "first")
	release := c.block(l)
	c.cut(c.others(l)[0], true)
	stuck := c.others(l)[1]
	releaseFollower := c.block(stuck)
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := c.node(l).Apply(ctx, []byte("second"))
		done <- err
	}()
	// One disk, the follower's, gets it; the leader's own doesn't yet.
	releaseFollower()
	select {
	case err := <-done:
		t.Fatalf("a write came back with one disk of three holding it: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	one := newCluster(t, 1, 0)
	l = one.leader()
	release = one.block(l)
	go func() {
		_, err := one.node(l).Apply(context.Background(), []byte("only"))
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("a lone server's write came back before its disk had it: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A leader from before part answers takes a success to mean everything is
// on disk, so it gets none until it is.
func TestOldLeaderGetsNoPartAnswer(t *testing.T) {
	c := newCluster(t, 1, 0)
	c.peers = []string{"n1", "n2"} // n1 never leads: it waits for n2's vote
	c.stop("n1")
	c.start("n1")
	n := c.node("n1")
	// The new term goes to disk first: that write is made with mu held.
	if resp := n.HandleAppend(&AppendRequest{Term: 9, Leader: "n2"}); !resp.Success {
		t.Fatalf("heartbeat: %+v", resp)
	}
	release := c.block("n1")
	req := &AppendRequest{Term: 9, Leader: "n2", Entries: []Entry{{Index: 1, Term: 9, Data: []byte("a")}}}
	done := make(chan *AppendResponse, 1)
	go func() { done <- n.HandleAppend(req) }()
	select {
	case resp := <-done:
		t.Fatalf("answered %+v with the entry not on disk", resp)
	case <-time.After(200 * time.Millisecond):
	}
	// The same from a leader that takes a part answer: a success, with
	// nothing of it on disk.
	part := *req
	part.Partial = true
	if resp := n.HandleAppend(&part); !resp.Success || resp.LastIndex != 0 {
		t.Fatalf("part answer %+v, want a success with nothing on disk", resp)
	}
	release()
	if resp := <-done; !resp.Success || resp.LastIndex != 1 {
		t.Fatalf("answer %+v, want a success with 1 on disk", resp)
	}
	// A node that closes while it waits says no.
	release2 := c.block("n1")
	req2 := &AppendRequest{Term: 9, Leader: "n2", PrevIndex: 1, PrevTerm: 9, Entries: []Entry{{Index: 2, Term: 9, Data: []byte("b")}}}
	go func() { done <- n.HandleAppend(req2) }()
	time.Sleep(50 * time.Millisecond)
	closed := make(chan struct{})
	go func() { c.stop("n1"); close(closed) }()
	if resp := <-done; resp.Success {
		t.Fatalf("answer %+v from a node that closed before its disk had the entry", resp)
	}
	release2()
	<-closed
	if _, err := n.Apply(context.Background(), nil); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

// A snapshot is written off mu too: a leader that compacts on a slow disk
// goes on leading, and what it wrote reads back.
func TestCompactingOnASlowDisk(t *testing.T) {
	c := newCluster(t, 3, 5)
	l := c.leader()
	c.apply(l, "first")
	term := c.node(l).Status().Term
	c.slow(l, 300*time.Millisecond)
	want := []string{"first"}
	start := time.Now()
	for i := range 30 {
		want = append(want, fmt.Sprint(i))
		c.apply(l, fmt.Sprint(i))
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("30 writes took %v: they waited for the leader's disk", took)
	}
	c.waitCompacted(l)
	if st := c.node(l).Status(); st.Role != "leader" || st.Term != term {
		t.Fatalf("the leader of term %d is now %+v", term, st)
	}
	c.stop(l)
	c.start(l)
	c.waitItems(l, want)
}

// A closed node answers no and writes nothing: in a test, and in a server
// that restarts its Raft, another node may have its directory by then.
func TestClosedNodeWritesNothing(t *testing.T) {
	c := newCluster(t, 1, 0)
	c.peers = []string{"n1", "n2"}
	c.stop("n1")
	c.start("n1")
	n := c.node("n1")
	c.stop("n1")
	read := func() string {
		var all []byte
		for _, name := range []string{"state.json", "log", "snapshot.json"} {
			b, _ := os.ReadFile(filepath.Join(c.dirs["n1"], name))
			all = append(append(all, name...), b...)
		}
		return string(all)
	}
	before := read()
	if resp := n.HandleVote(&VoteRequest{Term: 50, Candidate: "n2", LastIndex: 99, LastTerm: 49}); resp.Granted {
		t.Errorf("a closed node granted a vote: %+v", resp)
	}
	if resp := n.HandleAppend(&AppendRequest{Term: 51, Leader: "n2", PrevIndex: 1, PrevTerm: 1, Entries: []Entry{{Index: 2, Term: 51}}}); resp.Success {
		t.Errorf("a closed node took entries: %+v", resp)
	}
	if _, err := n.HandleSnapshot(&SnapshotRequest{Term: 52, Leader: "n2", Index: 9, IndexTerm: 51, Data: []byte("[]")}); !errors.Is(err, ErrClosed) {
		t.Errorf("a closed node took a snapshot: %v", err)
	}
	if after := read(); after != before {
		t.Errorf("a closed node wrote to its directory:\n%s\nbefore:\n%s", after, before)
	}
}

// hung grants every vote and never answers anything else: a peer whose
// machine is there and whose disk isn't.
type hung struct{ calls atomic.Int64 }

func (h *hung) Vote(_ context.Context, _ string, req *VoteRequest) (*VoteResponse, error) {
	return &VoteResponse{Term: req.Term, Granted: true}, nil
}

func (h *hung) Append(ctx context.Context, _ string, _ *AppendRequest) (*AppendResponse, error) {
	h.calls.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (h *hung) InstallSnapshot(ctx context.Context, _ string, _ *SnapshotRequest) (*SnapshotResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// Close used to wait for the calls in flight to time out, an election
// timeout each and four for a snapshot: a leader with a silent follower
// took that long to stop.
func TestCloseGivesUpItsCalls(t *testing.T) {
	tr := &hung{}
	n, err := New(Config{
		ID: "n1", Peers: []string{"n1", "n2", "n3"}, Dir: t.TempDir(), FSM: &listFSM{}, Transport: tr,
		Heartbeat: 10 * time.Millisecond, ElectionTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(20 * time.Second); !n.IsLeader() || tr.calls.Load() < 2; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no leader with its calls out: %+v, %d calls", n.Status(), tr.calls.Load())
		}
	}
	start := time.Now()
	n.Close()
	if took := time.Since(start); took > time.Second {
		t.Errorf("Close took %v with two calls in flight", took)
	}
}

// What the log's writes cost is in Status: a disk that stalls is seen
// there, and in the server's metrics, before a leader loses its place.
func TestStatusHasWhatTheDiskCosts(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.slow(l, 30*time.Millisecond)
	before := c.node(l).Status()
	for i := range 3 {
		c.apply(l, fmt.Sprint(i))
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		st := c.node(l).Status()
		n, took := st.Syncs-before.Syncs, st.SyncSeconds-before.SyncSeconds
		if n >= 1 && took >= 0.03 && st.SyncMax >= 0.03 && st.OnDisk == st.LastIndex {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 3 writes to a 30ms disk: %d syncs in %.3fs, longest %.3fs, %d of %d on disk", n, took, st.SyncMax, st.OnDisk, st.LastIndex)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
