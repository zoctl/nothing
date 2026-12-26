package server

import (
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

const maxPolicyBytes = 1 << 20

var errWorkerKeys = errors.New("workerKeysFile needs a private regular file up to 1 MiB with unique worker, digest and UTC expiry per line, plus Run name/UID for workspaceOnly workers")

func validWorkspaceRun(pin string) bool {
	name, raw, _ := strings.Cut(pin, "/")
	uid, err := strconv.ParseUint(raw, 10, 64)
	return spec.ValidName(name, 63) == nil && err == nil && uid != 0 && strconv.FormatUint(uid, 10) == raw
}

// WorkerCredential creates the two private files' contents offline. Only
// installing the record on servers gives this credential any authority.
func WorkerCredential(name string, ttl time.Duration, pin string) (token, record string, err error) {
	if spec.ValidName(name, 63) != nil || ttl < time.Minute || ttl > 30*24*time.Hour {
		return "", "", errors.New("need a valid worker name and a lifetime from 1m to 720h")
	}
	if pin != "" {
		if !validWorkspaceRun(pin) {
			return "", "", errors.New("need a workspace Run name/UID")
		}
		pin = " " + pin
	}
	var b [32]byte
	rand.Read(b[:])
	token = fmt.Sprintf("%s%x", workerPrefix, b)
	expires := time.Now().UTC().Add(ttl).Format(time.RFC3339)
	return token, name + " " + tokenHash(token) + " " + expires + pin + "\n", nil
}

// Recheck the contents, not timestamps or inode numbers. A missing or bad
// replacement must never keep the last good credentials working.
type workerKeyCache struct {
	network *WorkerNetwork
	mu      sync.Mutex
	data    []byte
	workers Workers // immutable; expiry is checked on use, not at load time
	// A newer read can invalidate a queued write without doing file I/O
	// under the Raft lock, even if the replacement was unreadable.
	revision atomic.Uint64
}

func (c *workerKeyCache) load(path string, placements Workers) Workers {
	c.mu.Lock()
	defer c.mu.Unlock()
	data, ok := readPrivatePolicy(path)
	if ok && c.workers != nil && bytes.Equal(data, c.data) {
		return c.workers
	}
	revision := c.revision.Add(1)
	c.data, c.workers = data, nil
	if ok {
		c.workers = c.network.parse(data, placements)
		for name, worker := range c.workers {
			worker.keyRevision = revision
			c.workers[name] = worker
		}
	}
	return c.workers
}

func readPrivatePolicy(path string) ([]byte, bool) {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > maxPolicyBytes {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxPolicyBytes+1))
	return data, err == nil && len(data) <= maxPolicyBytes && int64(len(data)) == info.Size()
}

func parseWorkerKeys(data []byte, placements Workers) Workers {
	return (*WorkerNetwork)(nil).parse(data, placements)
}

func (n *WorkerNetwork) parse(data []byte, placements Workers) Workers {
	addresses := map[string]bool{}
	active := Workers{}
	hashes := map[string]bool{}
	const utc = "2006-01-02T15:04:05Z"
	for line := range strings.Lines(string(data)) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) < 3 || len(fields) > 4 {
			return nil
		}
		name, hash := fields[0], fields[1]
		worker, known := placements[name]
		if n != nil {
			worker, known = n.placement(name)
			if !known || addresses[worker.Address] {
				return nil
			}
			addresses[worker.Address] = true
		}
		_, duplicate := active[name]
		if !known || duplicate || !hex256(hash) || hashes[hash] {
			return nil
		}
		if worker.WorkspaceOnly != (len(fields) == 4) {
			return nil
		}
		if worker.WorkspaceOnly {
			if !validWorkspaceRun(fields[3]) {
				return nil
			}
			worker.workspaceRun = fields[3]
		}
		if n != nil && name != enrollmentName(worker.IP, hash, worker.workspaceRun) {
			return nil
		}
		expires, err := time.Parse(utc, fields[2])
		if err != nil || expires.Format(utc) != fields[2] || expires.IsZero() {
			return nil
		}
		worker.TokenSHA256 = hash
		worker.expires = expires
		active[name] = worker
		hashes[hash] = true
	}
	return active
}

func (s *Server) activeWorkers() Workers {
	if s.cfg.WorkerKeysFile == "" {
		return s.cfg.Workers
	}
	return s.workerKeys.load(s.cfg.WorkerKeysFile, s.cfg.Workers)
}

func (worker Worker) validAt(now time.Time) bool {
	return worker.TokenSHA256 != "" && (worker.expires.IsZero() || now.Before(worker.expires))
}

// Read the key file once per placement pass, outside both locks. A rotation
// must not borrow the old key's heartbeat, even on an unchanged Node.
func (s *Server) workerGrants(v *ctrl.View) {
	if s.cfg.WorkerKeysFile == "" {
		return
	}
	active := s.activeWorkers()
	v.WorkerGrants = make(map[string]ctrl.WorkerGrant)
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, n := range v.Nodes {
		if _, reserved := s.placement(name); !reserved || !n.Status.Ready {
			continue
		}
		var grant ctrl.WorkerGrant
		if w, ok := active[name]; ok && w.workspaceRun == n.Status.WorkspaceRun {
			grant.Expires, grant.Revision = w.expires, w.keyRevision
			grant.Confirmed = s.workerBeats[name] == w.TokenSHA256 && s.beats[name] == v.Seen[name]
			if s.cfg.WorkerNetwork.Reserved(name) || n.Status.Enrolled {
				grant.Confirmed = grant.Confirmed && n.Status.Enrolled && s.cfg.WorkerNetwork.Reserved(name) && s.heartbeatFreshLocked(n, v.LeaderTerm, v.Now, active)
			}
		}
		v.WorkerGrants[name] = grant
	}
}

// Writes may spend time waiting for a body. A watch can wait minutes.
// Recheck the same name and key after the wait, not just at admission.
func (s *Server) workerScope(w http.ResponseWriter, r *http.Request) (Worker, bool) {
	if s.cfg.WorkerKeysFile == "" {
		return Worker{}, true
	}
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	name := r.PathValue("name")
	worker := s.activeWorkers()[name]
	// An administrator's node writes must not turn a dedicated worker
	// into general capacity, even when no key is installed.
	admin := subtle.ConstantTimeCompare([]byte(token), []byte(s.cfg.Token)) == 1
	placement, _ := s.placement(name)
	if admin && !placement.WorkspaceOnly && !s.cfg.WorkerNetwork.Reserved(name) {
		return Worker{}, true
	}
	if worker.validAt(time.Now()) && (admin || subtle.ConstantTimeCompare([]byte(tokenHash(token)), []byte(worker.TokenSHA256)) == 1) {
		if admin {
			worker.TokenSHA256 = "" // an admin heartbeat doesn't prove the worker has this key
		}
		return worker, true
	}
	writeErr(w, http.StatusUnauthorized, errors.New("invalid worker credential"))
	return Worker{}, false
}
