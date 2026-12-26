package server

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Stamp the transition once on the proposing server, never during replay.
func (s *Server) raftEvent(term uint64, change, id string) []byte {
	b := &store.Batch{Time: time.Now().UTC(), Raft: &store.RaftEvent{
		Term: term, Type: change, MemberID: memberID(id), AuditOnly: !s.cfg.RaftEvents,
	}}
	if s.cfg.Audit {
		b.Audit = "raft"
	}
	return store.Encode(b)
}

// Only Auth sets this after verifying an observer's events permission.
// Never trust the caller's X-Nothing-By header for authorization.
type eventObserverKey struct{}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	// Auth also serves clusters configured without an admin credential.
	observer, _ := r.Context().Value(eventObserverKey{}).(string)
	if !clusterKey(s.cfg.Token) || observer == "" && !s.adminBearer(r) {
		writeErr(w, http.StatusUnauthorized, errors.New("events require the cluster token or an events observer"))
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["since"]) > 1 || len(q["object"]) > 1 {
		writeErr(w, http.StatusBadRequest, errors.New("invalid event query"))
		return
	}
	var object string
	if q.Get("object") == store.RaftObject {
		object = store.RaftObject
	} else if q.Has("object") {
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
