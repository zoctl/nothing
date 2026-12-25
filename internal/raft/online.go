package raft

import (
	"context"
	"encoding/json"
	"errors"
)

// MaxCheckpoint is the limit on the complete snapshot.json, before encryption.
const MaxCheckpoint = 128 << 20

var ErrCheckpointSize = errors.New("checkpoint exceeds 128 MiB")

// OnlineCheckpoint commits a no-op before taking a snapshot. A partitioned
// leader can still look ready, but can't pass this barrier without a quorum.
func (n *Node) OnlineCheckpoint(ctx context.Context) ([]byte, error) {
	if !n.Ready() {
		return nil, ErrNotLeader
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := n.Apply(ctx, nil); err != nil {
		return nil, err
	}
	snap, err := n.appliedCheckpoint(ctx)
	if err != nil {
		return nil, err
	}
	// Data alone expands by a third in JSON. Don't encode a store that
	// can't fit. Neither the encoding nor the caller's I/O holds Raft up.
	if len(snap.Data) > MaxCheckpoint/4*3 {
		return nil, ErrCheckpointSize
	}
	raw, err := json.Marshal(snap)
	if len(raw) > MaxCheckpoint {
		return nil, ErrCheckpointSize
	}
	if err != nil {
		return nil, err
	}
	// Encoding a large checkpoint can outlast a term. Recheck before
	// handing the bytes to the caller, not while it writes the response.
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, ErrClosed
	}
	if n.role != Leader || n.handing || n.term != snap.Term {
		return nil, ErrLeadershipLost
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return raw, nil
}

func (n *Node) appliedCheckpoint(ctx context.Context) (snapshot, error) {
	// As in maybeSnapshot, exclude both the applier and snapshot install,
	// but let replication and elections continue while the FSM serializes.
	n.applyMu.Lock()
	defer n.applyMu.Unlock()
	if err := ctx.Err(); err != nil {
		return snapshot{}, err
	}
	data, err := n.cfg.FSM.Snapshot()
	if err != nil {
		return snapshot{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return snapshot{}, ErrClosed
	}
	if n.role != Leader || n.handing || n.applied < n.noopIndex {
		return snapshot{}, ErrLeadershipLost
	}
	// The log may already contain a new, uncommitted configuration.
	i := n.applied
	return snapshot{Index: i, Term: n.termAt(i), Peers: n.peersAt(i), Data: data}, nil
}
