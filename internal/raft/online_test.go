package raft

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestApplyIfWaitsForPrefix(t *testing.T) {
	n := &Node{role: Leader, term: 1, applied: 1, commit: 2, log: []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	conflict := errors.New("concurrent report")
	check := func() error { return conflict }
	if _, err := n.ApplyIf(ctx, nil, check); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("checked stale state: %v", err)
	}
	n.applied = 2
	n.publish()
	if _, err := n.ApplyIf(t.Context(), nil, check); !errors.Is(err, conflict) || n.lastIndex() != 2 {
		t.Fatalf("rejected write: %v", err)
	}
	c := newCluster(t, 1, 64)
	n = c.node(c.leader())
	if _, err := n.ApplyIf(t.Context(), []byte("ok"), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
}
func TestOnlineCheckpoint(t *testing.T) {
	c := newCluster(t, 3, 1)
	id := c.leader()
	n := c.node(id)
	c.apply(id, "one")
	before := n.Status()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	raw, err := n.OnlineCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var snap snapshot
	if json.Unmarshal(raw, &snap) != nil || snap.Index != before.Applied+1 || snap.Term != before.Term ||
		!slices.Equal(snap.Peers, before.Peers) || string(snap.Data) != `["one"]` {
		t.Fatal("checkpoint does not include the barrier and committed state")
	}

	// Even if it still thinks it's the leader, it can't commit a new barrier.
	c.cut(id, true)
	if raw, err := n.OnlineCheckpoint(ctx); err == nil || raw != nil {
		t.Fatal("isolated leader returned a checkpoint")
	}
}

func TestAppliedCheckpointPrefix(t *testing.T) {
	// Freeze the applier just after a configuration change. The next data
	// entry is committed but not applied, and the last config isn't committed.
	n := &Node{
		cfg:  Config{FSM: &listFSM{items: []string{"one"}}},
		role: Leader, term: 3, noopIndex: 5, applied: 7, commit: 8,
		snapPeers: []string{"a"},
		log: []Entry{
			{Index: 4, Term: 2},
			{Index: 5, Term: 3},
			{Index: 6, Term: 3, Data: []byte("one")},
			{Index: 7, Term: 3, Conf: []string{"a", "b"}},
			{Index: 8, Term: 3, Data: []byte("two")},
			{Index: 9, Term: 3, Conf: []string{"a", "b", "c"}},
		},
	}
	n.reconfigure()
	snap, err := n.appliedCheckpoint(t.Context())
	if err != nil || snap.Index != 7 || snap.Term != 3 || !slices.Equal(snap.Peers, []string{"a", "b"}) || string(snap.Data) != `["one"]` {
		t.Fatal("included a later entry or missed the applied configuration")
	}
	n.role = Follower
	if _, err := n.appliedCheckpoint(t.Context()); !errors.Is(err, ErrLeadershipLost) {
		t.Fatal("ignored leadership loss after the barrier")
	}
}
