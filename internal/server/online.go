package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/raft"
)

const BackupPrefix = "backup-v1."

func ValidBackupToken(token string) bool {
	raw, ok := strings.CutPrefix(token, BackupPrefix)
	return ok && hex256(raw)
}

// ValidateBackup rejects a scoped credential in place of the cluster key,
// even on nodes where the snapshot endpoint is off.
func ValidateBackup(token, digest, path string, secureServer bool) error {
	if strings.HasPrefix(token, observerPrefix) {
		return errors.New("an observer credential cannot be an agent token")
	}
	if strings.HasPrefix(token, api.PushPrefix) {
		return errors.New("a push credential cannot be an agent token")
	}
	if strings.HasPrefix(token, api.NamespaceAdminPrefix) {
		return errors.New("a namespace administrator credential cannot be an agent token")
	}
	if strings.HasPrefix(token, PromoterPrefix) {
		return errors.New("a promoter credential cannot be an agent token")
	}
	if strings.HasPrefix(token, BackupPrefix) {
		return errors.New("a backup credential cannot be an agent token")
	}
	if digest != "" && (!secureServer || !clusterKey(token) || !hex256(digest)) {
		return errors.New("backupTokenSHA256 needs a lower-case SHA-256 digest on a TLS-only server with a cluster token")
	}
	if path != "" {
		if digest != "" || !secureServer || !clusterKey(token) {
			return errors.New("backupKeysFile needs a TLS-only server with a cluster token and no backupTokenSHA256")
		}
		if backupKeys(path) == nil {
			return errors.New("backupKeysFile needs a private regular file up to 1 MiB with unique SHA-256 digest and UTC expiry per line")
		}
	}
	return nil
}

// A missing or malformed replacement must never keep an old grant alive.
func backupKeys(path string) map[string]time.Time {
	data, ok := readPrivatePolicy(path)
	if !ok {
		return nil
	}
	keys := make(map[string]time.Time)
	const utc = "2006-01-02T15:04:05Z"
	for line := range strings.Lines(string(data)) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) != 2 || !hex256(fields[0]) || !keys[fields[0]].IsZero() {
			return nil
		}
		expiry, err := time.Parse(utc, fields[1])
		if err != nil || expiry.IsZero() || expiry.Format(utc) != fields[1] {
			return nil
		}
		keys[fields[0]] = expiry
	}
	return keys
}

// WithBackup routes this credential directly to the export handler. It
// never authenticates a request to the mux, including on followers.
func (s *Server) WithBackup(other http.Handler) http.Handler {
	if s.cfg.BackupTokenSHA256 == "" && s.cfg.BackupKeysFile == "" {
		return other
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.Header.Get("Authorization"), "Bearer "+BackupPrefix) {
			s.handleOnlineSnapshot(w, r)
			return
		}
		other.ServeHTTP(w, r)
	})
}

func (s *Server) snapshotAuthorized(r *http.Request) bool {
	auth := r.Header.Values("Authorization")
	if len(auth) != 1 || !clusterKey(s.cfg.Token) {
		return false
	}
	if subtle.ConstantTimeCompare([]byte(auth[0]), []byte("Bearer "+s.cfg.Token)) == 1 {
		return true
	}
	token, ok := strings.CutPrefix(auth[0], "Bearer ")
	if !ok || !s.delegationTLS() || r.Method != http.MethodPost || r.URL.Path != "/v1/snapshot" || r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery || !ValidBackupToken(token) {
		return false
	}
	digest := tokenHash(token)
	if path := s.cfg.BackupKeysFile; path != "" {
		expires := backupKeys(path)[digest]
		return time.Now().Before(expires)
	}
	return subtle.ConstantTimeCompare([]byte(digest), []byte(s.cfg.BackupTokenSHA256)) == 1
}

// Never proxy the checkpoint. Auth also permits clusters without a token,
// but this exports the entire store, including KV and sealed Secrets.
func (s *Server) handleOnlineSnapshot(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.TLS == nil || s.cfg.Scheme != "https" {
		writeErr(w, http.StatusForbidden, errors.New("snapshot requires TLS"))
		return
	}
	if !s.snapshotAuthorized(r) {
		writeErr(w, http.StatusUnauthorized, errors.New("snapshot requires a cluster or backup token"))
		return
	}
	if !s.export.TryLock() {
		writeErr(w, http.StatusTooManyRequests, errors.New("checkpoint already in progress"))
		return
	}
	defer s.export.Unlock()
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	raw, err := s.raft.OnlineCheckpoint(ctx)
	if errors.Is(err, raft.ErrCheckpointSize) {
		writeErr(w, http.StatusRequestEntityTooLarge, raft.ErrCheckpointSize)
		return
	}
	if err != nil || ctx.Err() != nil {
		writeErr(w, http.StatusServiceUnavailable, errors.New("checkpoint unavailable; try the leader"))
		return
	}
	// Checkpointing may have outlasted a grant. Recheck before releasing any bytes.
	if s.cfg.BackupKeysFile != "" && !s.snapshotAuthorized(r) {
		writeErr(w, http.StatusUnauthorized, errors.New("snapshot authorization expired or revoked"))
		return
	}
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(2 * time.Minute)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		writeErr(w, http.StatusServiceUnavailable, errors.New("cannot set checkpoint deadline"))
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.Write(raw)
}
