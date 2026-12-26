package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/raft"
)

const BackupPrefix = "backup-v1."

func ValidBackupToken(token string) bool {
	raw, ok := strings.CutPrefix(token, BackupPrefix)
	return ok && hex256(raw)
}

// ValidateBackup rejects a scoped credential in place of the cluster key,
// even on nodes where the snapshot endpoint is off.
func ValidateBackup(token, digest string, secureServer bool) error {
	if strings.HasPrefix(token, observerPrefix) {
		return errors.New("an observer credential cannot be an agent token")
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
	return nil
}

// WithBackup routes this credential directly to the export handler. It
// never authenticates a request to the mux, including on followers.
func (s *Server) WithBackup(other http.Handler) http.Handler {
	if s.cfg.BackupTokenSHA256 == "" {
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
	return ok && r.Method == http.MethodPost && r.URL.Path == "/v1/snapshot" && r.URL.RawPath == "" && r.URL.RawQuery == "" && !r.URL.ForceQuery &&
		ValidBackupToken(token) && subtle.ConstantTimeCompare([]byte(tokenHash(token)), []byte(s.cfg.BackupTokenSHA256)) == 1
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
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(2 * time.Minute)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		writeErr(w, http.StatusServiceUnavailable, errors.New("cannot set checkpoint deadline"))
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.Write(raw)
}
