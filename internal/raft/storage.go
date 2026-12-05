package raft

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
)

// storage keeps a node's durable state in one directory: the term and vote,
// the latest snapshot, and the log after it. Every write is synced before it
// returns, since Raft's promises depend on it. The log is written by one
// goroutine at a time (Node.syncer once the node runs).
type storage struct {
	dir string
	log *os.File
	// delay, in tests, is a slow disk: it runs before every write. gone
	// is the power cut: no write after it reaches the disk.
	delay atomic.Pointer[func()]
	gone  atomic.Bool
	// cut is how many bytes loadLog dropped from the end of the log.
	cut int64
}

// lost waits out a slow disk in tests, and says whether the write it was
// called for is dropped. Outside tests it's never.
func (s *storage) lost() bool {
	if d := s.delay.Load(); d != nil {
		(*d)()
	}
	return s.gone.Load()
}

// noSync, in this package's tests, leaves out the sync itself: dozens of
// nodes share the test machine's disk, and a real sync there takes longer
// than the tests' election timeouts when they all want one.
var noSync atomic.Bool

func (s *storage) sync(f *os.File) error {
	if noSync.Load() {
		return nil
	}
	return f.Sync()
}

type hardState struct {
	Term     uint64 `json:"term"`
	VotedFor string `json:"voted_for"`
}

type snapshot struct {
	Index uint64   `json:"index"`
	Term  uint64   `json:"term"`
	Peers []string `json:"peers,omitempty"` // the configuration at Index; Config.Peers when empty
	Data  []byte   `json:"data"`
}

func openStorage(dir string) (*storage, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &storage{dir: dir}, nil
}

func (s *storage) path(name string) string { return filepath.Join(s.dir, name) }

// writeFile replaces name atomically: a temporary file, synced, renamed, and
// the directory synced.
func (s *storage) writeFile(name string, data []byte) error {
	if s.lost() {
		return nil
	}
	tmp := s.path(name + ".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := s.sync(f); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path(name)); err != nil {
		return err
	}
	return s.syncDir()
}

func (s *storage) syncDir() error {
	if noSync.Load() {
		return nil
	}
	d, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (s *storage) saveHardState(h hardState) error {
	b, err := json.Marshal(h)
	if err != nil {
		return err
	}
	return s.writeFile("state.json", b)
}

func (s *storage) loadHardState() (hardState, error) {
	var h hardState
	b, err := os.ReadFile(s.path("state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return h, nil
	}
	if err != nil {
		return h, err
	}
	return h, json.Unmarshal(b, &h)
}

func (s *storage) saveSnapshot(snap snapshot) error {
	b, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	return s.writeFile("snapshot.json", b)
}

func (s *storage) loadSnapshot() (snapshot, error) {
	var snap snapshot
	b, err := os.ReadFile(s.path("snapshot.json"))
	if errors.Is(err, os.ErrNotExist) {
		return snap, nil
	}
	if err != nil {
		return snap, err
	}
	return snap, json.Unmarshal(b, &snap)
}

// The log file is a run of records: length (4 bytes), CRC-32 of the body
// (4 bytes), then the entry as JSON. A torn record at the end, from a crash
// mid-write, is cut off on load.

func encodeEntry(e Entry) ([]byte, error) { return appendRecord(nil, e) }

// appendRecord adds e's record to buf.
func appendRecord(buf []byte, e Entry) ([]byte, error) {
	body, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(body)))
	buf = binary.BigEndian.AppendUint32(buf, crc32.ChecksumIEEE(body))
	return append(buf, body...), nil
}

// encodeEntries is the records of entries, one after the other.
func encodeEntries(entries []Entry) ([]byte, error) {
	// About its size from the start: the data is base64 in the JSON.
	size := 0
	for _, e := range entries {
		size += 96 + len(e.Data)*4/3
	}
	buf := make([]byte, 0, size)
	var err error
	for _, e := range entries {
		if buf, err = appendRecord(buf, e); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

// loadLog reads every intact record and leaves the file open for appends,
// truncated after the last good one.
func (s *storage) loadLog() ([]Entry, error) {
	f, err := os.OpenFile(s.path("log"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	var entries []Entry
	var good int64
	var body []byte // one for every record: decoding copies what it keeps
	r := bufio.NewReader(f)
	for {
		var head [8]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			break
		}
		n := binary.BigEndian.Uint32(head[0:4])
		// A length the rest of the file can't hold is a torn record, not
		// a reason to make room for it.
		if int64(n) > st.Size()-good-8 {
			break
		}
		body = slices.Grow(body[:0], int(n))[:n]
		if _, err := io.ReadFull(r, body); err != nil {
			break
		}
		if crc32.ChecksumIEEE(body) != binary.BigEndian.Uint32(head[4:8]) {
			break
		}
		var e Entry
		if err := json.Unmarshal(body, &e); err != nil {
			break
		}
		entries = append(entries, e)
		good += 8 + int64(n)
	}
	if good != st.Size() {
		s.cut = st.Size() - good
		// Synced: an append after it must not land behind what was cut.
		err := f.Truncate(good)
		if err == nil {
			err = s.sync(f)
		}
		if err != nil {
			f.Close()
			return nil, err
		}
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	s.log = f
	return entries, nil
}

func (s *storage) appendLog(entries []Entry) error {
	if s.lost() {
		return nil
	}
	buf, err := encodeEntries(entries)
	if err != nil {
		return err
	}
	if _, err := s.log.Write(buf); err != nil {
		return err
	}
	return s.sync(s.log)
}

// rewriteLog replaces the whole log, after a conflict truncated it or a
// snapshot compacted it.
func (s *storage) rewriteLog(entries []Entry) error {
	buf, err := encodeEntries(entries)
	if err != nil {
		return err
	}
	if s.log != nil {
		s.log.Close()
	}
	if err := s.writeFile("log", buf); err != nil {
		return err
	}
	f, err := os.OpenFile(s.path("log"), os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("reopen log: %w", err)
	}
	s.log = f
	return nil
}

func (s *storage) close() error {
	if s.log == nil {
		return nil
	}
	return s.log.Close()
}
