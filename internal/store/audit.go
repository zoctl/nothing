package store

import (
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// AuditRecord describes a committed mutation, not an attempted request.
// Never copy request data, KV keys, object contents or free-form messages.
type AuditRecord struct {
	Index      uint64    `json:"index"`
	Time       time.Time `json:"time"`
	Actor      string    `json:"actor"`
	Action     string    `json:"action"`
	Object     string    `json:"object"`
	UID        uint64    `json:"uid,omitempty"`
	Generation uint64    `json:"generation,omitempty"`
	Changes    int64     `json:"changes,omitempty"`
	Term       uint64    `json:"term,omitempty"`
	MemberID   int64     `json:"memberID,string,omitempty"`
}

// AuditPage is one complete read. A cursor below UnavailableThrough may
// have missed writes, including part of a batch at that very index.
type AuditPage struct {
	Index              uint64        `json:"index"`
	UnavailableThrough uint64        `json:"unavailableThrough"`
	Records            []AuditRecord `json:"records"`
}

// Check rejects a truncated or inconsistent export before a client displays
// it or advances its cursor. A nil cursor requests the retained window.
func (p *AuditPage) Check(index uint64, since *uint64) error {
	if index == 0 || index != p.Index || p.Records == nil || len(p.Records) > keepAudit || p.UnavailableThrough > index ||
		since != nil && (*since > index || *since < p.UnavailableThrough) {
		return errors.New("invalid or incomplete audit page")
	}
	var last uint64
	for _, e := range p.Records {
		if e.Index == 0 || e.Index < last || e.Index > index || since != nil && e.Index <= *since || !e.valid() {
			return errors.New("inconsistent audit record")
		}
		last = e.Index
	}
	return nil
}

const keepAudit = 4096

type auditRing struct {
	items   []AuditRecord
	first   int
	through uint64
}

func (r *auditRing) add(e AuditRecord) {
	// Apply the same allowlist to snapshots, including those from newer peers.
	if !e.valid() {
		r.through = max(r.through, e.Index)
		return
	}
	e.Time = e.Time.UTC()
	if len(r.items) < keepAudit {
		r.items = append(r.items, e)
		return
	}
	r.through = max(r.through, r.items[r.first].Index)
	r.items[r.first] = e
	r.first = (r.first + 1) % keepAudit
}

func (e AuditRecord) valid() bool {
	switch e.Action {
	case "leaderElected", "voterAdded", "voterRemoved":
		return e.Actor == "raft" && e.Object == RaftObject && e.Term != 0 && e.MemberID >= 0
	case "txn", "grant", "revoke":
		return e.Actor == "kv" && e.Object == "KV/cluster" && e.Changes > 0
	case "recover":
		return e.Actor == "recovery" && e.Object == RaftObject
	case "create", OpPut, OpStatus, OpDelete, "rollback":
	default:
		return false
	}
	kind, name, _ := strings.Cut(e.Object, "/")
	if !slices.Contains(spec.Kinds, kind) || spec.ValidName(name, 63) != nil {
		return false
	}
	switch e.Actor {
	case "admin", "controller", "recovery":
		return true
	}
	role, id, _ := strings.Cut(e.Actor, "/")
	return (role == "worker" || role == "run" || role == "push" || role == "promoter" || role == "admin") && spec.ValidName(id, 63) == nil
}

func (s *Store) auditPage() *AuditPage {
	r := s.audit
	if r == nil {
		return nil
	}
	records := make([]AuditRecord, 0, len(r.items))
	records = append(records, r.items[r.first:]...)
	records = append(records, r.items[:r.first]...)
	return &AuditPage{Index: s.index, UnavailableThrough: r.through, Records: records}
}

func (s *Store) Audit() *AuditPage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.auditPage()
}

func (s *Store) restoreAudit(page *AuditPage) {
	s.audit = nil
	if page == nil {
		return
	}
	r := &auditRing{through: page.UnavailableThrough}
	var last uint64
	for _, e := range page.Records {
		if e.Index == 0 || e.Index < last || e.Index > s.index {
			r.through = s.index
			continue
		}
		r.add(e)
		last = e.Index
	}
	s.audit = r
}

func (b *Batch) record(index uint64, action, object string) AuditRecord {
	return AuditRecord{Index: index, Time: b.Time, Actor: b.Audit, Action: action, Object: object}
}

func (r *auditRing) object(index uint64, b *Batch, op *Op, before, after *spec.Object) {
	action := op.Type
	switch {
	case before == nil:
		action = "create"
	case after == nil:
		after = before
	case b.ManualRollback && before.Generation != after.Generation:
		action = "rollback"
	}
	e := b.record(index, action, after.Ref())
	e.UID, e.Generation = after.UID, after.Generation
	r.add(e)
}

// Count only the taken branches. Issuing an empty delete or a read-only
// transaction doesn't produce a write, even if it went through Raft.
func txnChanges(t *TxnResult) int64 {
	var n int64
	for _, r := range t.Responses {
		switch {
		case r.Put:
			n++
		case r.Deleted != nil:
			n += *r.Deleted
		case r.Txn != nil:
			n += txnChanges(r.Txn)
		}
	}
	return n
}

func (s *Store) auditedKV(index uint64, b *Batch) any {
	before := len(s.kv.keys) + len(s.kv.leases)
	result := s.applyKV(index, b.KV)
	e := b.record(index, "", "KV/cluster")
	switch v := result.(type) {
	case *TxnResult:
		e.Action, e.Changes = "txn", txnChanges(v)
	case *Lease:
		e.Action, e.Changes = "grant", 1
	case nil:
		e.Action, e.Changes = "revoke", int64(before-len(s.kv.keys)-len(s.kv.leases))
	}
	if e.Changes > 0 {
		s.audit.add(e)
	}
	return result
}
