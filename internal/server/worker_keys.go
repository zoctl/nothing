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
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const maxWorkerKeys = 1 << 20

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
	mu      sync.Mutex
	data    []byte
	workers Workers // immutable; expiry is checked on use, not at load time
}

func (c *workerKeyCache) load(path string, placements Workers) Workers {
	c.mu.Lock()
	defer c.mu.Unlock()
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > maxWorkerKeys {
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(f, maxWorkerKeys+1))
	if err != nil || len(data) > maxWorkerKeys || int64(len(data)) != info.Size() {
		return nil
	}
	if c.workers != nil && bytes.Equal(data, c.data) {
		return c.workers
	}
	c.data = data
	c.workers = parseWorkerKeys(data, placements)
	return c.workers
}

func parseWorkerKeys(data []byte, placements Workers) Workers {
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
	if admin && !s.cfg.Workers[name].WorkspaceOnly {
		return Worker{}, true
	}
	if worker.validAt(time.Now()) && (admin || subtle.ConstantTimeCompare([]byte(tokenHash(token)), []byte(worker.TokenSHA256)) == 1) {
		return worker, true
	}
	writeErr(w, http.StatusUnauthorized, errors.New("invalid worker credential"))
	return Worker{}, false
}
