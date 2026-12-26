package server

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
)

// Only the authenticating handler assigns an actor. X-Nothing-By is a
// caller-supplied display name, not proof of identity.
type auditActorKey struct{}

func (s *Server) handleAudit(w http.ResponseWriter, r *http.Request, _ uint64, observer bool) {
	if observer || !s.adminBearer(r) {
		writeErr(w, http.StatusForbidden, errors.New("audit requires the cluster token"))
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q) > 0 && (len(q) != 1 || len(q["since"]) != 1) {
		writeErr(w, http.StatusBadRequest, errors.New("invalid audit query"))
		return
	}
	var since uint64
	if q.Has("since") {
		since, err = strconv.ParseUint(q.Get("since"), 10, 64)
		if err != nil {
			writeErr(w, http.StatusBadRequest, errors.New("since must be an index"))
			return
		}
	}
	if !s.cfg.Audit {
		writeErr(w, http.StatusConflict, errors.New("auditing disabled on leader"))
		return
	}
	page := s.store.Audit()
	if page == nil || page.Index < since {
		writeErr(w, http.StatusServiceUnavailable, errors.New("audit cursor ahead of leader"))
		return
	}
	if q.Has("since") && since < page.UnavailableThrough {
		writeErr(w, http.StatusGone, errors.New("incomplete audit history after cursor"))
		return
	}
	for len(page.Records) > 0 && page.Records[0].Index <= since {
		page.Records = page.Records[1:]
	}
	writeJSON(w, page.Index, page)
}
