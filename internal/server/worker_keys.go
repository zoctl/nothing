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

type workerKeyRecord struct {
	name, digest, run string
	expires           time.Time
}

// scanWorkerKeys checks the file format and uniqueness independently of
// placement. The byte range includes the line ending, if any.
func scanWorkerKeys(data []byte, visit func(workerKeyRecord, int, int) bool) bool {
	names, hashes := map[string]bool{}, map[string]bool{}
	const utc = "2006-01-02T15:04:05Z"
	end := 0
	for line := range strings.Lines(string(data)) {
		start := end
		end += len(line)
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) < 3 || len(fields) > 4 {
			return false
		}
		key := workerKeyRecord{name: fields[0], digest: fields[1]}
		if spec.ValidName(key.name, 63) != nil || names[key.name] || !hex256(key.digest) || hashes[key.digest] {
			return false
		}
		names[key.name], hashes[key.digest] = true, true
		if len(fields) == 4 {
			key.run = fields[3]
			if !validWorkspaceRun(key.run) {
				return false
			}
		}
		expires, err := time.Parse(utc, fields[2])
		if err != nil || expires.Format(utc) != fields[2] || expires.IsZero() {
			return false
		}
		key.expires = expires
		if !visit(key, start, end) {
			return false
		}
	}
	return true
}

func (n *WorkerNetwork) parse(data []byte, placements Workers) Workers {
	addresses := map[string]bool{}
	active := Workers{}
	ok := scanWorkerKeys(data, func(key workerKeyRecord, _, _ int) bool {
		worker, known := placements[key.name]
		if n != nil {
			worker, known = n.placement(key.name)
			if !known || addresses[worker.Address] || key.name != enrollmentName(worker.IP, key.digest, key.run) {
				return false
			}
			addresses[worker.Address] = true
		}
		if !known || worker.WorkspaceOnly != (key.run != "") {
			return false
		}
		worker.TokenSHA256 = key.digest
		worker.expires = key.expires
		worker.workspaceRun = key.run
		active[key.name] = worker
		return true
	})
	if !ok {
		return nil
	}
	return active
}

// RetireWorkerKey prepares a replacement policy offline. It does not check
// placements or install the result.
func RetireWorkerKey(keyPath, keysPath string) ([]byte, error) {
	keyInfo, keyErr := os.Lstat(keyPath)
	keysInfo, keysErr := os.Lstat(keysPath)
	if keyErr != nil || keysErr != nil || !keyInfo.Mode().IsRegular() || !keysInfo.Mode().IsRegular() ||
		os.SameFile(keyInfo, keysInfo) {
		return nil, errors.New("need separate regular worker.key and worker.keys files")
	}
	data, ok := readPrivatePolicy(keyPath)
	var target workerKeyRecord
	valid := ok && scanWorkerKeys(data, func(key workerKeyRecord, _, _ int) bool {
		if target.name != "" {
			return false
		}
		target = key
		return true
	})
	if !valid || target.run == "" {
		return nil, errors.New("worker.key must be a private file with one Run-pinned credential")
	}
	policy, ok := readPrivatePolicy(keysPath)
	var start, end int
	valid = ok && scanWorkerKeys(policy, func(key workerKeyRecord, lo, hi int) bool {
		if key == target {
			start, end = lo, hi
		}
		return true // Validate the rest of the policy even after a match.
	})
	if !valid {
		return nil, errWorkerKeys
	}
	if end == 0 {
		return nil, errors.New("no exact one-run credential match in worker.keys")
	}
	return append(policy[:start], policy[end:]...), nil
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
	v.TenantOwners, v.TenantWorkers = s.tenants.owners, s.tenants.workers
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
