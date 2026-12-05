package raft

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// alone is n1 of a cluster whose other servers the test plays: it never
// leads, since nobody votes for it.
func alone(t *testing.T) (*cluster, *Node) {
	t.Helper()
	c := newCluster(t, 1, 0)
	c.peers = []string{"n1", "n2", "n3"}
	c.stop("n1")
	c.start("n1")
	return c, c.node("n1")
}

func entries(from, to, term uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Index: i, Term: term, Data: []byte{byte(i)}})
	}
	return out
}

// A log that was cut and written anew isn't on disk until the new one is:
// stable has to come down with the cut, or the entries that replaced the
// cut ones are acknowledged with the old ones still on disk.
func TestCutLogIsntAcknowledgedBeforeItsOnDisk(t *testing.T) {
	c, n := alone(t)
	if resp := n.HandleAppend(&AppendRequest{Term: 1, Leader: "n2", Entries: entries(1, 3, 1)}); !resp.Success || resp.LastIndex != 3 {
		t.Fatalf("first entries: %+v", resp)
	}
	if resp := n.HandleAppend(&AppendRequest{Term: 2, Leader: "n3", PrevIndex: 1, PrevTerm: 1}); !resp.Success {
		t.Fatalf("heartbeat of the new term: %+v", resp)
	}
	release := c.block("n1")
	req := &AppendRequest{Term: 2, Leader: "n3", PrevIndex: 1, PrevTerm: 1, Entries: entries(2, 3, 2), Partial: true}
	if resp := n.HandleAppend(req); !resp.Success || resp.LastIndex > 1 {
		t.Fatalf("answer %+v with the cut log not on disk, want a success with 1 on disk", resp)
	}
	whole := *req
	whole.Partial = false
	done := make(chan *AppendResponse, 1)
	go func() { done <- n.HandleAppend(&whole) }()
	select {
	case resp := <-done:
		t.Fatalf("answered %+v with the cut log not on disk", resp)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	if resp := <-done; !resp.Success || resp.LastIndex != 3 {
		t.Fatalf("answer %+v, want a success with 3 on disk", resp)
	}
	c.stop("n1")
	c.start("n1")
	if got := c.node("n1").termAt(3); got != 2 {
		t.Errorf("after a restart entry 3 is of term %d, want 2", got)
	}
}

// A follower whose log went another way says where the term the leader
// disagrees with began in it, so the leader is back at the fork in a call
// or two and not one for every entry.
func TestConflictSkipsTheTerm(t *testing.T) {
	_, n := alone(t)
	n.HandleAppend(&AppendRequest{Term: 1, Leader: "n2", Entries: entries(1, 5, 1)})
	n.HandleAppend(&AppendRequest{Term: 2, Leader: "n2", PrevIndex: 5, PrevTerm: 1, Entries: entries(6, 55, 2)})
	// n3 leads term 3 with 1 to 5 of term 1 and its own from 6 on.
	resp := n.HandleAppend(&AppendRequest{Term: 3, Leader: "n3", PrevIndex: 55, PrevTerm: 3})
	if resp.Success || resp.LastIndex != 5 {
		t.Fatalf("refusal %+v, want one that sends the leader back to 5", resp)
	}
	resp = n.HandleAppend(&AppendRequest{Term: 3, Leader: "n3", PrevIndex: 5, PrevTerm: 1, Entries: entries(6, 60, 3)})
	if !resp.Success || resp.LastIndex != 60 {
		t.Fatalf("after the fork: %+v", resp)
	}
	// A log that's only short says so, as before.
	if resp := n.HandleAppend(&AppendRequest{Term: 3, Leader: "n3", PrevIndex: 70, PrevTerm: 3}); resp.Success || resp.LastIndex != 60 {
		t.Fatalf("short log: %+v", resp)
	}
}

// A length in a torn record's header made loadLog set aside that much
// memory, up to 1 GiB, before it found the file too short.
func TestTornLengthTakesNoMemory(t *testing.T) {
	dir := t.TempDir()
	st, err := openStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.loadLog(); err != nil {
		t.Fatal(err)
	}
	if err := st.appendLog(entries(1, 3, 1)); err != nil {
		t.Fatal(err)
	}
	st.close()
	f, err := os.OpenFile(filepath.Join(dir, "log"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	var head [8]byte
	binary.BigEndian.PutUint32(head[:4], 1<<30)
	f.Write(head[:])
	f.Write([]byte("torn"))
	f.Close()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	st, _ = openStorage(dir)
	got, err := st.loadLog()
	runtime.ReadMemStats(&after)
	if err != nil || len(got) != 3 {
		t.Fatalf("%d entries, %v", len(got), err)
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 1<<20 {
		t.Errorf("loading took %d bytes of memory for a torn record", grew)
	}
	// The torn tail is gone, and an append lands right after the last
	// good record.
	if err := st.appendLog(entries(4, 4, 1)); err != nil {
		t.Fatal(err)
	}
	st.close()
	st, _ = openStorage(dir)
	if got, err := st.loadLog(); err != nil || len(got) != 4 {
		t.Fatalf("after an append: %d entries, %v", len(got), err)
	}
	st.close()
}

// terms answers appends by the term they come in: the first term's calls
// to a peer never return until let go, later ones succeed at once.
type terms struct {
	mu    sync.Mutex
	first uint64
	gate  chan struct{}
	later atomic.Int64
}

func (h *terms) Vote(_ context.Context, _ string, req *VoteRequest) (*VoteResponse, error) {
	return &VoteResponse{Term: req.Term, Granted: true}, nil
}

func (h *terms) Append(_ context.Context, _ string, req *AppendRequest) (*AppendResponse, error) {
	h.mu.Lock()
	if h.first == 0 {
		h.first = req.Term
	}
	first := h.first
	h.mu.Unlock()
	if req.Term == first {
		<-h.gate // a transport that doesn't honor its context's end
		return nil, context.DeadlineExceeded
	}
	h.later.Add(1)
	return &AppendResponse{Term: req.Term, Success: true, LastIndex: req.PrevIndex + uint64(len(req.Entries))}, nil
}

func (h *terms) InstallSnapshot(context.Context, string, *SnapshotRequest) (*SnapshotResponse, error) {
	return nil, errCut
}

// A leader that lost its term and won a later one sent a peer nothing
// while a call from the old term was still out, a snapshot for up to four
// election timeouts: the peer heard no leader, and the leader no quorum.
func TestNewTermDoesntWaitForTheOldTermsCalls(t *testing.T) {
	tr := &terms{gate: make(chan struct{})}
	n, err := New(Config{
		ID: "n1", Peers: []string{"n1", "n2", "n3"}, Dir: t.TempDir(), FSM: &listFSM{}, Transport: tr,
		Heartbeat: 10 * time.Millisecond, ElectionTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	defer close(tr.gate) // first: Close waits for the calls
	wait := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: %+v", what, n.Status())
			}
		}
	}
	wait("no leader", n.IsLeader)
	first := n.Status().Term
	// Its calls to both peers hang; with no answer it steps down, and
	// wins the next term.
	wait("no later term", func() bool { return n.IsLeader() && n.Status().Term > first })
	wait("nothing sent in the later term", func() bool { return tr.later.Load() >= 2 })
}

// A server that never answered was a voter at once when the log was
// shorter than a batch: with nothing known of it, it counted as caught up.
func TestAddVoterWaitsForAnAnswer(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "a")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := c.node(l).AddVoter(ctx, "n9"); err == nil {
		t.Errorf("a server nobody reaches was added: %v", c.node(l).Peers())
	}
	if got := c.node(l).Peers(); len(got) != 3 {
		t.Errorf("servers %v", got)
	}
	c.apply(l, "b") // and the three go on
}

// An entry with no data reads back from the wire and from disk as a
// leader's no-op, which the state machine never sees. The leader that took
// it still had the empty slice and applied it, alone.
func TestEmptyDataIsTheSameEverywhere(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, "a")
	for _, data := range [][]byte{nil, {}} {
		if _, err := c.node(l).Apply(context.Background(), data); err != nil {
			t.Fatal(err)
		}
	}
	c.apply(l, "b")
	for _, id := range c.ids {
		c.waitItems(id, []string{"a", "b"})
	}
	c.stop(l)
	c.start(l)
	c.waitItems(l, []string{"a", "b"})
}

// A follower some entries behind when the leader compacts its log was
// sent the whole snapshot: the entries it lacked had just been cut. With
// writes coming, the slower followers are always a little behind.
func TestFollowerJustBehindGetsEntries(t *testing.T) {
	c := newCluster(t, 5, 20)
	l := c.leader()
	slow := c.others(l)[:2]
	for _, id := range slow {
		c.slow(id, 3*time.Millisecond)
	}
	var want []string
	for i := range 200 {
		want = append(want, fmt.Sprint(i))
		c.apply(l, want[i])
	}
	for _, id := range c.ids {
		c.waitItems(id, want)
	}
	if n := c.net.snaps.Load(); n > 0 {
		t.Fatalf("%d snapshots sent to followers that were never 200 entries behind", n)
	}
}

// One far behind still gets the snapshot, and what's kept of the cut log
// is bounded.
func TestTrailIsBounded(t *testing.T) {
	c := newBigCluster(t, 3, 2000)
	l := c.leader()
	big := strings.Repeat("x", 4<<10)
	for range 2100 {
		if _, err := c.node(l).Apply(context.Background(), []byte(big)); err != nil {
			t.Fatal(err)
		}
	}
	c.waitCompacted(l)
	n := c.node(l)
	n.mu.Lock()
	entries, size := len(n.trail), 0
	for _, e := range n.trail {
		size += len(e.Data)
	}
	n.mu.Unlock()
	if entries == 0 || entries > maxTrail+1 || size > maxTrailBytes+len(big) {
		t.Fatalf("%d entries of %d bytes kept behind the snapshot", entries, size)
	}
}

// What one call carries is bounded in bytes, not only in entries: 512
// entries of an apply's largest size would be gigabytes in one request.
func TestAppendIsBoundedInBytes(t *testing.T) {
	c := newBigCluster(t, 3, 0)
	l := c.leader()
	lagging := c.others(l)[0]
	c.cut(lagging, true)
	big := strings.Repeat("x", 256<<10)
	var want []string
	for range 40 { // 10 MiB
		want = append(want, big)
		c.apply(l, big)
	}
	c.net.bytes.Store(0)
	c.cut(lagging, false)
	c.waitItems(lagging, want)
	if got := c.net.bytes.Load(); got > maxBatchBytes+int64(len(big)) {
		t.Fatalf("one call carried %d bytes of entries, over %d", got, maxBatchBytes)
	}
}

// A call with entries gets time for their size on top of the election
// timeout: megabytes over a slow link took longer than that, the call was
// given up and the same batch sent again, for ever.
func TestAppendGetsTimeForItsSize(t *testing.T) {
	c := newBigCluster(t, 3, 0)
	l := c.leader()
	c.apply(l, strings.Repeat("x", 2<<20))
	given, size := time.Duration(c.net.given.Load()), c.net.givenFor.Load()
	if want := time.Duration(size>>10) * time.Millisecond; size < 2<<20 || given < want {
		t.Fatalf("a call with %d bytes of entries was given %v, want %v or more", size, given, want)
	}
}

// A log cut at load says so: a torn write is the usual reason, and damage
// further in, which looks the same, must not go unseen.
func TestCutLogIsLogged(t *testing.T) {
	c := newCluster(t, 1, 0)
	c.leader()
	c.apply("n1", "a")
	c.apply("n1", "b")
	c.stop("n1")
	path := filepath.Join(c.dirs["n1"], "log")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b[:len(b)-3], 0o600); err != nil {
		t.Fatal(err)
	}
	var out logs
	c.logf = out.logf
	c.start("n1")
	c.waitItems("n1", []string{"a"})
	if !out.has("n1 dropped") || !out.has("bytes at the end of its log, after 2 whole entries") {
		t.Fatalf("nothing said about the cut log: %q", out.lines)
	}
}
