package web

import (
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

func report(c *api.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cmd, kind, name := r.PathValue("cmd"), r.PathValue("kind"), r.PathValue("name")
		if !diagnostic.Valid(cmd, kind, name) {
			http.NotFound(w, r)
			return
		}
		data, err := diagnostic.Read(r.Context(), c, cmd, kind, name)
		respond(w, data, err)
	}
}

// Preserve exact Raft indexes and lifetimes even above JS's safe integer range.
type eventRow struct {
	Index      uint64    `json:"index,string"`
	Time       time.Time `json:"time"`
	Object     string    `json:"object"`
	UID        uint64    `json:"uid,string"`
	Generation uint64    `json:"generation,string"`
	Type       string    `json:"type"`
	Approver   string    `json:"approver,omitempty"`
	Term       uint64    `json:"term,string,omitempty"`
	MemberID   int64     `json:"memberID,string,omitempty"`
	Decision   string    `json:"decision,omitempty"`
	Node       string    `json:"node,omitempty"`
}

type auditRow struct {
	Index      uint64    `json:"index,string"`
	Time       time.Time `json:"time"`
	Actor      string    `json:"actor"`
	Action     string    `json:"action"`
	Object     string    `json:"object"`
	UID        uint64    `json:"uid,string,omitempty"`
	Generation uint64    `json:"generation,string,omitempty"`
	Changes    int64     `json:"changes,string,omitempty"`
	Term       uint64    `json:"term,string,omitempty"`
	MemberID   int64     `json:"memberID,string,omitempty"`
}

func audit(c *api.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var page store.AuditPage
		index, err := c.Get(r.Context(), "/v1/audit", &page)
		if err != nil || page.Check(index, nil) != nil {
			http.Error(w, "Audit unavailable. Check leader quorum, tuning.audit and the console's cluster credential.", http.StatusBadGateway)
			return
		}
		rows := make([]auditRow, len(page.Records))
		for i, e := range page.Records {
			rows[i] = auditRow(e)
		}
		respond(w, struct {
			Index              uint64     `json:"index,string"`
			UnavailableThrough uint64     `json:"unavailableThrough,string"`
			Records            []auditRow `json:"records"`
		}{index, page.UnavailableThrough, rows}, nil)
	}
}

func events(c *api.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		path := "/v1/events"
		if k, n := r.PathValue("kind"), r.PathValue("name"); k != "" {
			if !slices.Contains(spec.Kinds, k) || spec.ValidName(n, 63) != nil {
				http.NotFound(w, r)
				return
			}
			path += "?object=" + url.QueryEscape(k+"/"+n)
		}
		var list []store.ClusterEvent
		if err := c.DoWithin(r.Context(), 5*time.Second, http.MethodGet, path, nil, &list); err != nil || list == nil {
			http.Error(w, "Cluster events unavailable. Check server support and the console's cluster credential.", http.StatusBadGateway)
			return
		}
		rows := make([]eventRow, len(list))
		for i, e := range list {
			rows[i] = eventRow(e)
		}
		respond(w, rows, nil)
	}
}
