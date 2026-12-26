package server

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Only Auth sets this after verifying an observer's events permission.
// Never trust the caller's X-Nothing-By header for authorization.
type eventObserverKey struct{}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	// Auth also serves clusters configured without an admin credential.
	token := s.cfg.Token
	auth := r.Header.Values("Authorization")
	admin := len(auth) == 1 && subtle.ConstantTimeCompare([]byte(auth[0]), []byte("Bearer "+token)) == 1
	observer, _ := r.Context().Value(eventObserverKey{}).(string)
	if !clusterKey(token) || (!admin && observer == "") {
		writeErr(w, http.StatusUnauthorized, errors.New("events require the cluster token or an events observer"))
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["since"]) > 1 || len(q["object"]) > 1 {
		writeErr(w, http.StatusBadRequest, errors.New("invalid event query"))
		return
	}
	var object string
	if q.Has("object") {
		kind, name, _ := strings.Cut(q.Get("object"), "/")
		kind, ok := spec.KnownKind(kind)
		if !ok || spec.ValidName(name, 63) != nil {
			writeErr(w, http.StatusBadRequest, errors.New("object must be Kind/name"))
			return
		}
		object = kind + "/" + name
	}
	var since uint64
	var start time.Time
	if q.Has("since") {
		v := q.Get("since")
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			since = n
		} else if t, err := time.Parse(time.RFC3339, v); err == nil {
			start = t
		} else if d, err := time.ParseDuration(v); err == nil && d >= 0 {
			start = time.Now().Add(-d)
		} else {
			writeErr(w, http.StatusBadRequest, errors.New("since must be an index, RFC3339 time or duration"))
			return
		}
	}
	all, index := s.store.ClusterEvents()
	if index < since {
		writeErr(w, http.StatusServiceUnavailable, errors.New("event cursor ahead of this server"))
		return
	}
	matches := all[:0]
	for _, e := range all {
		if e.Index > since && !e.Time.Before(start) && (object == "" || e.Object == object) {
			matches = append(matches, e)
		}
	}
	writeJSON(w, index, matches)
}
