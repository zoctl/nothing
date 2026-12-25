package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

type recoveryOptions struct {
	oldFile, newFile string
	peers            files
	omitPools        bool
}

func (r recoveryOptions) prepare(data []byte) (*store.Batch, error) {
	if len(r.peers) != 3 && len(r.peers) != 5 {
		return nil, errors.New("recovery needs 3 or 5 replacement voters")
	}
	seen := map[netip.Addr]bool{}
	for _, p := range r.peers {
		addr, err := netip.ParseAddrPort(p)
		ip := addr.Addr()
		if err != nil || addr.Port() == 0 || addr.String() != p || !ip.IsGlobalUnicast() || ip.Is4In6() || ip.Zone() != "" || seen[ip] {
			return nil, errors.New("each -peer needs a distinct unicast IP and port")
		}
		seen[ip] = true
	}
	old, err := readSnapshotFile(r.oldFile, 4096, true)
	if err != nil {
		return nil, errors.New("need a private original cluster token file")
	}
	next, err := readSnapshotFile(r.newFile, 128, true)
	if err != nil {
		return nil, errors.New("need a private replacement token file from nothing token")
	}
	st := store.New()
	if err := st.Restore(data); err != nil {
		return nil, errors.New("invalid recovery store")
	}
	return server.RecoveryBatch(st, strings.TrimSpace(string(old)), strings.TrimSpace(string(next)), r.omitPools)
}

func (r recoveryOptions) run(ctx context.Context, out io.Writer, dest string, index uint64, data []byte) error {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		return err
	}
	var batch *store.Batch
	if dest == "" {
		r.peers = files{"drill-a", "drill-b", "drill-c"}
		// Even a drill must replicate a real FSM write. An empty batch
		// advances the store index without changing any object or key.
		batch = &store.Batch{Atomic: true}
	} else {
		if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
			return errors.New("recovery needs an unused destination")
		}
		var err error
		batch, err = r.prepare(data)
		if err != nil {
			return err
		}
	}
	applied, state, err := rehearse(ctx, index, data, r.peers, batch)
	if err != nil {
		return err
	}
	var summary struct{ Objects, KV, Leases []struct{} }
	if json.Unmarshal(state, &summary) != nil || !validSnapshotStore(applied, state) {
		return errors.New("invalid recovered store")
	}
	result := "drill passed; no seed saved, Secret decryption not tested"
	if dest != "" {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := raft.WriteRecoverySeed(dest, applied, state, r.peers); err != nil {
			return err
		}
		counts := map[string]int{}
		for _, op := range batch.Ops {
			if op.Object != nil {
				counts[op.Object.Kind]++
			} else {
				counts[op.Kind]++
			}
		}
		result = fmt.Sprintf("wrote replacement seed at index %d; Secrets resealed: %d; Pools omitted: %d; Nodes reset: %d; "+
			"Instances stopped in seed: %d; maintenance Jobs cancelled: %d\nKeep isolated. Starting agents can run workloads and retry Jobs.",
			applied, counts[spec.KindSecret], counts[spec.KindPool], counts[spec.KindNode], counts[spec.KindInstance], counts[spec.KindJob])
	}
	_, err = fmt.Fprintf(out, "%s\nsource Raft index %d; voters: %d; objects: %d; keys: %d; leases: %d; isolated recovery %s\n"+
		"Excludes later writes, volumes, agent files and external data. No agents started.\n",
		result, index, len(r.peers), len(summary.Objects), len(summary.KV), len(summary.Leases), time.Since(start).Round(time.Millisecond))
	return err
}

// Only the Raft transport runs. In particular don't construct a server:
// restored schedules and cloud pools must never see a controller here.
func rehearse(ctx context.Context, index uint64, data []byte, peers []string, batch *store.Batch) (rev uint64, state []byte, err error) {
	dir, err := os.MkdirTemp("", "nothing-recovery-*")
	if err != nil {
		return 0, nil, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	if filepath.Clean(dir) != dir {
		return 0, nil, errors.New("recovery requires a clean temporary directory path")
	}
	links := new(recoveryLinks)
	var nodes []*raft.Node
	var stores []*store.Store
	for i, id := range peers {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		path := filepath.Join(dir, fmt.Sprint(i))
		if err := raft.WriteRecoverySeed(path, index, data, peers); err != nil {
			return 0, nil, err
		}
		st := store.New()
		n, errOpen := raft.New(raft.Config{
			ID: id, Dir: path, FSM: st, Transport: links,
			Heartbeat: 30 * time.Millisecond, ElectionTimeout: 300 * time.Millisecond,
		})
		if errOpen != nil {
			return 0, nil, errOpen
		}
		defer func() { err = errors.Join(err, n.Close()) }()
		got, e := st.Snapshot()
		if e != nil || !bytes.Equal(got, data) || !slices.Equal(n.Peers(), peers) {
			return 0, nil, errors.New("restored voter does not match checkpoint and membership")
		}
		nodes = append(nodes, n)
		stores = append(stores, st)
		links.nodes.Store(id, n)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	leader, err := recoveryLeader(ctx, nodes)
	if err != nil {
		return 0, nil, err
	}
	v, err := leader.Apply(ctx, store.Encode(batch))
	if err != nil {
		return 0, nil, err
	}
	if result, ok := v.(*store.Result); !ok || len(result.Errors) != 0 || len(result.Objects) != len(batch.Ops) {
		return 0, nil, errors.New("recovery batch rejected")
	}
	for _, st := range stores {
		if st.Wait(ctx, index) <= index {
			return 0, nil, errors.New("not all recovery voters applied the write")
		}
		got, e := st.Snapshot()
		if e != nil || (state != nil && !bytes.Equal(got, state)) {
			return 0, nil, errors.New("recovery voters disagree")
		}
		state, rev = got, st.Index()
	}
	return rev, state, ctx.Err()
}

func recoveryLeader(ctx context.Context, nodes []*raft.Node) (*raft.Node, error) {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-tick.C:
			for _, n := range nodes {
				if n.Ready() && n.HealthyVoters(time.Second) == len(nodes) {
					return n, nil
				}
			}
		}
	}
}

// Voter IDs are opaque map keys, never dial targets. Elections can
// start while another voter is still loading a large snapshot.
type recoveryLinks struct{ nodes sync.Map }

func (l *recoveryLinks) Vote(ctx context.Context, id string, r *raft.VoteRequest) (*raft.VoteResponse, error) {
	n, ok := l.nodes.Load(id)
	if !ok {
		return nil, raft.ErrClosed
	}
	return n.(*raft.Node).HandleVote(r), nil
}
func (l *recoveryLinks) Append(ctx context.Context, id string, r *raft.AppendRequest) (*raft.AppendResponse, error) {
	n, ok := l.nodes.Load(id)
	if !ok {
		return nil, raft.ErrClosed
	}
	return n.(*raft.Node).HandleAppend(r), nil
}
func (l *recoveryLinks) InstallSnapshot(ctx context.Context, id string, r *raft.SnapshotRequest) (*raft.SnapshotResponse, error) {
	n, ok := l.nodes.Load(id)
	if !ok {
		return nil, raft.ErrClosed
	}
	return n.(*raft.Node).HandleSnapshot(r)
}
