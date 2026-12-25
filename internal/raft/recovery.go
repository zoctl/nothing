package raft

import (
	"encoding/json"
	"errors"
)

// DecodeCheckpoint reads a copy of snapshot.json without starting a node.
// Only the compacted prefix is known to be committed offline. The hard state
// has no commit index, and even opening the log can truncate a torn tail.
// Return the state machine data, not a configuration to bootstrap with.
func DecodeCheckpoint(raw []byte) (index uint64, data []byte, err error) {
	var snap snapshot
	if json.Unmarshal(raw, &snap) != nil || snap.Index == 0 || snap.Term == 0 || len(snap.Data) == 0 {
		return 0, nil, errors.New("invalid Raft snapshot.json")
	}
	return snap.Index, snap.Data, nil
}
