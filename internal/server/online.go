package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/zoctl/nothing/internal/raft"
)

// Never proxy the checkpoint. Auth also permits clusters without a token,
// but this exports the entire store, including KV and sealed Secrets.
func (s *Server) handleOnlineSnapshot(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.TLS == nil || s.cfg.Scheme != "https" {
		writeErr(w, http.StatusForbidden, errors.New("snapshot requires TLS"))
		return
	}
	token := s.cfg.Token
	auth := r.Header.Values("Authorization")
	if token == "" || IsWorkerToken(token) || len(auth) != 1 || subtle.ConstantTimeCompare([]byte(auth[0]), []byte("Bearer "+token)) != 1 {
		writeErr(w, http.StatusUnauthorized, errors.New("snapshot requires the cluster token"))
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
