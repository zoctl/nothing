package raft

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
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

// CheckRecoverySeed checks the final checkpoint, including the encoded
// size after recovery changes, without publishing it to disk.
func CheckRecoverySeed(index uint64, data []byte, peers []string) error {
	_, err := encodeRecoverySeed(index, data, peers)
	return err
}

func encodeRecoverySeed(index uint64, data []byte, peers []string) ([]byte, error) {
	if index == 0 || index >= math.MaxInt64 || len(data) == 0 || len(peers) < 3 || len(peers)%2 == 0 {
		return nil, errors.New("invalid recovery seed")
	}
	seen := make(map[string]bool, len(peers))
	for _, id := range peers {
		if id == "" || seen[id] {
			return nil, errors.New("invalid recovery voter")
		}
		seen[id] = true
	}
	b, err := json.Marshal(snapshot{Index: index, Term: 1, Data: data, Peers: peers})
	if len(b) > MaxCheckpoint {
		return nil, ErrCheckpointSize
	}
	return b, err
}

// WriteRecoverySeed starts a new Raft history, not a new member of the
// old cluster. Only the committed index and FSM cross that boundary. All
// replacement voters must start with copies of this same unopened seed.
func WriteRecoverySeed(dir string, index uint64, data []byte, peers []string) error {
	// storage.path joins file names, which cleans the directory. Don't
	// create one directory and then write through a different path.
	if dir != filepath.Clean(dir) {
		return errors.New("invalid recovery seed")
	}
	b, err := encodeRecoverySeed(index, data, peers)
	if err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	st := &storage{dir: dir}
	// No previous vote or log tail. Write the snapshot last so a failed
	// hard-state write can't leave a usable checkpoint behind.
	if err := st.saveHardState(hardState{Term: 1}); err != nil {
		return err
	}
	if err := st.writeFile("snapshot.json", b); err != nil {
		return err
	}
	parent := storage{dir: filepath.Dir(dir)}
	return parent.syncDir()
}
