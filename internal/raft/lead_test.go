package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The followers heard that an entry was committed with the leader's next
// call, a heartbeat later at most: whoever read from a follower saw a
// write that long after the leader had answered for it.
func TestFollowersHearOfACommitAtOnce(t *testing.T) {
	c := newTimedCluster(t, 3, 0, 200*time.Millisecond, 400*time.Millisecond)
	l := c.leader()
	var want []string
	for i := range 6 {
		time.Sleep(time.Duration(i*37) * time.Millisecond) // anywhere between two heartbeats
		v := fmt.Sprint("v", i)
		want = append(want, v)
		c.apply(l, v)
		start := time.Now()
		for _, id := range c.others(l) {
			for !slices.Equal(c.fsms[id].list(), want) {
				if time.Since(start) > 100*time.Millisecond {
					t.Fatalf("%s has %v %v after the leader answered for %s", id, c.fsms[id].list(), time.Since(start), v)
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
}

// lag answers every append after a wait, as a slow network would.
type lag struct {
	wait time.Duration
	dead atomic.Pointer[time.Duration] // how long the last snapshot call was given
	size atomic.Int64
	// behind, for one peer, refuses appends so that it's sent a snapshot.
	behind string
}

func (l *lag) Vote(_ context.Context, _ string, req *VoteRequest) (*VoteResponse, error) {
	return &VoteResponse{Term: req.Term, Granted: true}, nil
}

func (l *lag) Append(ctx context.Context, peer string, req *AppendRequest) (*AppendResponse, error) {
	select {
	case <-time.After(l.wait):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if peer == l.behind {
		return &AppendResponse{Term: req.Term}, nil
	}
	return &AppendResponse{Term: req.Term, Success: true, LastIndex: req.PrevIndex + uint64(len(req.Entries))}, nil
}

func (l *lag) InstallSnapshot(ctx context.Context, _ string, req *SnapshotRequest) (*SnapshotResponse, error) {
	if d, ok := ctx.Deadline(); ok {
		left := time.Until(d)
		l.dead.Store(&left)
		l.size.Store(int64(len(req.Data)))
	}
	return nil, errCut
}

type logs struct {
	mu    sync.Mutex
	lines []string
}

func (l *logs) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logs) has(s string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.lines, func(line string) bool { return strings.Contains(line, s) })
}

// An answer says a follower heard the leader when the call was sent, not
// when the answer came: a leader whose calls take most of an election
// timeout counted followers that had long stopped waiting for it, and went
// on answering reads as the leader.
func TestQuorumCountsFromWhenACallWasSent(t *testing.T) {
	const election = 200 * time.Millisecond
	var out logs
	n, err := New(Config{
		ID: "n1", Peers: []string{"n1", "n2", "n3"}, Dir: t.TempDir(), FSM: &listFSM{},
		Transport: &lag{wait: election * 9 / 10}, Logf: out.logf,
		Heartbeat: 10 * time.Millisecond, ElectionTimeout: election,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	for deadline := time.Now().Add(10 * election); !out.has("can't reach a quorum"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("it led all along with every follower %v behind: %+v", election*9/10, n.Status())
		}
	}
}

// A snapshot call had four election timeouts whatever its size: one that
// took longer to send and write was given up and sent again, for ever.
func TestSnapshotCallGetsTimeForItsSize(t *testing.T) {
	tr := &lag{behind: "n3"}
	n, err := New(Config{
		ID: "n1", Peers: []string{"n1", "n2", "n3"}, Dir: t.TempDir(), FSM: &listFSM{}, Transport: tr,
		Heartbeat: 10 * time.Millisecond, ElectionTimeout: 100 * time.Millisecond, SnapshotEvery: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	for deadline := time.Now().Add(5 * time.Second); !n.IsLeader(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
	}
	big := strings.Repeat("x", 1<<20)
	for range 8 {
		if _, err := n.Apply(context.Background(), []byte(big)); err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); tr.dead.Load() == nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no snapshot sent: %+v", n.Status())
		}
	}
	size, given := tr.size.Load(), *tr.dead.Load()
	if size < 2<<20 {
		t.Fatalf("a snapshot of %d bytes", size)
	}
	// A megabyte a second is slower than any link or disk here.
	if want := time.Duration(size>>20) * time.Second; given < want {
		t.Errorf("a snapshot of %d MiB was given %v, want %v or more", size>>20, given, want)
	}
}

// handoffCluster has an election timeout no test waits out: a leader found
// soon after one stopped was handed its place.
func handoffCluster(t *testing.T, size int) (*cluster, string) {
	t.Helper()
	c := newTimedCluster(t, size, 0, 20*time.Millisecond, 500*time.Millisecond)
	l := c.leader()
	c.apply(l, "a")
	return c, l
}

func handoff(n *Node, d time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return n.Handoff(ctx)
}

// A leader that stops hands its place over first. The cluster had no
// leader for an election timeout, and longer when the first election split.
func TestStoppingLeaderHandsOver(t *testing.T) {
	for _, size := range []int{2, 3, 5} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			c, l := handoffCluster(t, size)
			term := c.node(l).Status().Term
			start := time.Now()
			if err := handoff(c.node(l), 2*time.Second); err != nil {
				t.Fatal(err)
			}
			if st := c.node(l).Status(); st.Role == "leader" {
				t.Fatalf("it still leads after handing over: %+v", st)
			}
			if size > 2 {
				c.stop(l)
			}
			next := c.leader(c.others(l)...)
			if took := time.Since(start); took > 250*time.Millisecond {
				t.Fatalf("%s led after %v, with an election timeout of 500ms", next, took)
			}
			if st := c.node(next).Status(); st.Term != term+1 {
				t.Fatalf("%s leads term %d after term %d: more than one election", next, st.Term, term)
			}
			c.apply(next, "b")
			for _, id := range c.others(l) {
				c.waitItems(id, []string{"a", "b"})
			}
		})
	}
}

// With no follower to take it, Handoff says so and the leader carries on.
func TestHandoffWithNoOneToTakeIt(t *testing.T) {
	c, l := handoffCluster(t, 3)
	for _, id := range c.others(l) {
		c.cut(id, true)
	}
	if err := handoff(c.node(l), 200*time.Millisecond); !errors.Is(err, ErrNoHandoff) {
		t.Fatalf("Handoff with every follower cut off: %v", err)
	}
	for _, id := range c.others(l) {
		c.cut(id, false)
	}
	c.apply(l, "b")
}

// Servers of a version before Handoff never see the field: none stands,
// and the leader is told so in place of a wait. One that does stand gets
// no vote from the old ones, which hold on to a leader they hear from, and
// the leader of before leads on.
func TestHandoffAmongOlderServers(t *testing.T) {
	c, l := handoffCluster(t, 3)
	c.net.mu.Lock()
	for _, id := range c.others(l) {
		c.net.old[id] = true
	}
	c.net.mu.Unlock()
	start := time.Now()
	if err := handoff(c.node(l), 2*time.Second); !errors.Is(err, ErrNoHandoff) {
		t.Fatalf("Handoff to servers that don't know it: %v", err)
	}
	if took := time.Since(start); took > 250*time.Millisecond {
		t.Fatalf("it took %v to hear that no one takes it", took)
	}
	if st := c.node(l).Status(); st.Role != "leader" {
		t.Fatalf("it gave up leading with no one to take it: %+v", st)
	}
	c.apply(l, "b")
}

// A leader handing over takes no writes: one taken then would be lost to
// the next term with the writer still waiting.
func TestNoWritesWhileHandingOver(t *testing.T) {
	c, l := handoffCluster(t, 3)
	release := map[string]func(){}
	for _, id := range c.others(l) {
		release[id] = c.block(id)
	}
	// Something no follower has on disk, so the handoff waits.
	go c.node(l).Apply(context.Background(), []byte("b"))
	time.Sleep(50 * time.Millisecond)
	done := make(chan error, 1)
	go func() { done <- handoff(c.node(l), 5*time.Second) }()
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.node(l).Apply(ctx, []byte("c")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("a write to a leader handing over: %v", err)
	}
	for _, f := range release {
		f()
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	next := c.leader(c.others(l)...)
	c.waitItems(next, []string{"a", "b"})
}

// The place goes to a follower that has the whole log on disk, not to
// whichever answered last: one whose disk is behind answers too, and
// can't stand.
func TestHandoffGoesToOneWithTheWholeLog(t *testing.T) {
	c, l := handoffCluster(t, 3)
	behind, whole := c.others(l)[0], c.others(l)[1]
	release := c.block(behind)
	defer release()
	c.apply(l, "b")
	n := c.node(l)
	n.mu.Lock()
	n.lastAck[behind] = time.Now().Add(time.Hour)
	n.mu.Unlock()
	if err := handoff(n, time.Second); err != nil {
		t.Fatal(err)
	}
	if next := c.leader(whole, l); next != whole {
		t.Fatalf("%s leads, want %s: %s has the log on disk and %s doesn't", next, whole, whole, behind)
	}
}

// A server nobody reaches, whose own calls still go out (a listener
// that's refused: a certificate that ended, a firewall), hears no leader
// and asks for votes for as long as that lasts. The others, who do hear
// the leader, say no: the leader keeps its place and its term, and
// writes go on with the rest.
func TestServerNobodyReachesLeavesTheLeaderAlone(t *testing.T) {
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
	c.waitItems(f, []string{"a"})
	c.net.mu.Lock()
	c.net.deaf = map[string]bool{f: true}
	c.net.mu.Unlock()
	// Several election timeouts, first with nothing written, so its log
	// is as good as anyone's and only their hearing the leader says no,
	// then with writes.
	for i := 0; i < 20; i++ {
		time.Sleep(80 * time.Millisecond)
		if st := c.node(l).Status(); st.Role != "leader" || st.Term != term {
			t.Fatalf("leader %s was at term %d and is now %s at term %d", l, term, st.Role, st.Term)
		}
		if i >= 10 {
			c.apply(l, "b")
		}
	}
	if st := c.node(f).Status(); st.Term != term || st.Role == "leader" {
		t.Fatalf("the server nobody reaches is %s at term %d, the leader's is %d", st.Role, st.Term, term)
	}
	c.net.mu.Lock()
	c.net.deaf = nil
	c.net.mu.Unlock()
	c.apply(l, "c")
	c.waitItems(f, append(append([]string{"a"}, slices.Repeat([]string{"b"}, 10)...), "c"))
	if st := c.node(l).Status(); st.Role != "leader" || st.Term != term {
		t.Fatalf("leader %s lost its term %d once the server was back: %+v", l, term, st)
	}
}
