// Package store is the replicated state: every object by kind and name,
// changed only by Batches that Raft applies in order on every server.
// Stored objects are never changed in place; a write replaces them, so
// readers can hold on to what they got.
package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const (
	OpPut    = "put"    // meta and spec; status too when the object has one
	OpStatus = "status" // status only
	OpDelete = "delete"
)

// Op is one write. If, when set, is the Version the object must have
// (0: must not exist), so a write based on a stale read fails.
type Op struct {
	Type   string          `json:"type"`
	Object *spec.Object    `json:"object,omitempty"`
	Kind   string          `json:"kind,omitempty"`
	Name   string          `json:"name,omitempty"`
	Status json.RawMessage `json:"status,omitempty"`
	If     *uint64         `json:"if,omitempty"`
	// UID, when set, must be the object's UID.
	UID uint64 `json:"uid,omitempty"`
	// Leader-only read set. Never extend replicated op semantics in place.
	IfRollout *RolloutRead `json:"-"`
}

// RolloutRead records every instance owned by the Service and the nodes
// consulted for readiness (version zero means a missing node). Unrelated
// agent reports must not keep a rollout from making progress.
type RolloutRead struct {
	Instances map[string]uint64 `json:"instances"`
	Nodes     map[string]uint64 `json:"nodes"`
}

func (op *Op) ref() (string, string) {
	if op.Object != nil {
		return op.Object.Kind, op.Object.Name
	}
	return op.Kind, op.Name
}

// Put, Status and Delete build ops.
func Put(o *spec.Object) Op { return Op{Type: OpPut, Object: o} }
func Status(kind, name string, status json.RawMessage) Op {
	return Op{Type: OpStatus, Kind: kind, Name: name, Status: status}
}
func Delete(kind, name string) Op { return Op{Type: OpDelete, Kind: kind, Name: name} }

// IfVersion makes op conditional.
func (op Op) IfVersion(v uint64) Op { op.If = &v; return op }

// Batch is what goes in the Raft log. Atomic batches apply all their ops
// or none; others apply each op that can be.
type Batch struct {
	Ops    []Op      `json:"ops"`
	Atomic bool      `json:"atomic,omitempty"`
	Time   time.Time `json:"time"`
	// Only writes authorized by a named promoter set this.
	Approver string `json:"approver,omitempty"`
	// Event annotation only. Guarded rollbacks have their own status.
	ManualRollback bool `json:"manualRollback,omitempty"`
	// Raft is set only on election and configuration entries, without Ops.
	Raft *RaftEvent `json:"raft,omitempty"`
	// Persist the leader's choice so followers and log replay agree.
	DecisionEvents bool `json:"decisionEvents,omitempty"`
	// Set by the proposer, never taken from the request's identity headers.
	Audit string `json:"audit,omitempty"`
	// KV, when set, is a write to the KV space instead of objects.
	KV *KVOp `json:"kv,omitempty"`
	// BeforeAppend runs only on the leader against the applied prefix.
	BeforeAppend func() error `json:"-"`
}

// Result is what applying a batch did: the objects as written (nil for a
// delete or a failed op) and each op's error.
type Result struct {
	Objects []*spec.Object `json:"objects"`
	Errors  []string       `json:"errors,omitempty"`
}

// Err is the first op's error, if any. It still answers errors.Is for
// ErrConflict and ErrNotFound, though a Result carries only the text.
func (r *Result) Err() error {
	for _, e := range r.Errors {
		if e != "" {
			return opError(e)
		}
	}
	return nil
}

type opError string

func (e opError) Error() string { return string(e) }

func (e opError) Is(target error) bool {
	switch target {
	case ErrConflict:
		return strings.HasPrefix(string(e), ErrConflict.Error()+":")
	case ErrNotFound:
		return strings.HasSuffix(string(e), " "+ErrNotFound.Error())
	}
	return false
}

// ErrConflict is a write whose If didn't match; ErrNotFound a status or a
// delete of what isn't there.
var (
	ErrConflict = errors.New("conflict")
	ErrNotFound = errors.New("not found")
)

// HistoryKinds keep earlier specs for rollback.
var historyKinds = map[string]bool{
	spec.KindService: true, spec.KindJob: true, spec.KindSchedule: true, spec.KindRoute: true,
	spec.KindConfig: true, spec.KindPool: true, spec.KindWorkflow: true, spec.KindRepository: true,
}

const keepHistory = 10

type Store struct {
	mu      sync.RWMutex
	objects map[string]map[string]*spec.Object
	// sorted is each kind's objects by name, kept in step with objects:
	// a list is a copy of it, where sorting the map's took most of the
	// time of one.
	sorted  map[string][]*spec.Object
	index   uint64
	kindIdx map[string]uint64
	changed chan struct{}
	kv      kvState
	events  eventRing
	audit   *auditRing
}

func New() *Store {
	return &Store{objects: map[string]map[string]*spec.Object{}, sorted: map[string][]*spec.Object{}, kindIdx: map[string]uint64{}, changed: make(chan struct{})}
}

// Encode is a batch as Raft carries it.
func Encode(b *Batch) []byte {
	data, err := json.Marshal(b)
	if err != nil {
		panic(err)
	}
	return data
}

// Apply runs a batch from the log. It returns *Result, or an error for an
// atomic batch that failed.
func (s *Store) Apply(index uint64, data []byte) any {
	var b Batch
	if err := json.Unmarshal(data, &b); err != nil {
		return fmt.Errorf("bad batch: %w", err)
	}
	s.mu.Lock()
	defer func() {
		close(s.changed)
		s.changed = make(chan struct{})
		s.mu.Unlock()
	}()
	if b.Audit != "" && s.audit == nil {
		s.audit = &auditRing{through: s.index}
	} else if b.Audit == "" && s.audit != nil {
		// A leader without auditing leaves a gap, even across snapshots.
		s.audit.through = max(s.audit.through, index)
	}
	if index > s.index {
		s.index = index
	}
	if b.KV != nil {
		if b.Audit != "" {
			return s.auditedKV(index, &b)
		}
		return s.applyKV(index, b.KV)
	}
	res := &Result{Objects: make([]*spec.Object, len(b.Ops)), Errors: make([]string, len(b.Ops))}
	if e := b.Raft; e != nil && len(b.Ops) == 0 {
		if !e.AuditOnly {
			s.events.add(ClusterEvent{Index: index, Time: b.Time, Object: RaftObject, Type: e.Type, Term: e.Term, MemberID: e.MemberID})
		}
		if b.Audit != "" {
			a := b.record(index, e.Type, RaftObject)
			a.Term, a.MemberID = e.Term, e.MemberID
			s.audit.add(a)
		}
	}
	if b.Atomic {
		for i := range b.Ops {
			if err := s.check(&b.Ops[i]); err != nil {
				return err
			}
		}
	}
	failed := false
	for i := range b.Ops {
		op := &b.Ops[i]
		if err := s.check(op); err != nil {
			res.Errors[i] = err.Error()
			failed = true
			continue
		}
		kind, name := op.ref()
		before := s.objects[kind][name]
		res.Objects[i] = s.write(index, b.Time, op)
		s.events.record(index, &b, before, res.Objects[i])
		if b.Audit != "" {
			s.audit.object(index, &b, op, before, res.Objects[i])
		}
	}
	// Keep the recovery boundary even when the batch fills the entire ring.
	if b.Audit == "recovery" {
		s.audit.add(b.record(index, "recover", RaftObject))
	}
	if !failed {
		res.Errors = nil
	}
	return res
}

// CheckRollouts verifies the observed sets before the leader appends a batch.
func (s *Store) CheckRollouts(ops []Op) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	counts := make(map[string]int)
	for _, in := range s.sorted[spec.KindInstance] {
		counts[in.Owner]++
	}
	for i := range ops {
		op := &ops[i]
		if op.IfRollout == nil {
			continue
		}
		kind, name := op.ref()
		owner := kind + "/" + name
		if !s.matchesRollout(owner, counts[owner], op.IfRollout) {
			return fmt.Errorf("%w: %s rollout inputs changed", ErrConflict, owner)
		}
	}
	return nil
}
func (s *Store) matchesRollout(owner string, count int, read *RolloutRead) bool {
	if count != len(read.Instances) {
		return false // also catch a newly placed instance
	}
	for name, version := range read.Instances {
		in := s.objects[spec.KindInstance][name]
		if in == nil || in.Owner != owner || in.Version != version {
			return false
		}
	}
	for name, version := range read.Nodes {
		n := s.objects[spec.KindNode][name]
		if n == nil && version != 0 || n != nil && n.Version != version {
			return false
		}
	}
	return true
}

func (s *Store) check(op *Op) error {
	kind, name := op.ref()
	if kind == "" || name == "" {
		return errors.New("op without kind and name")
	}
	cur := s.objects[kind][name]
	switch op.Type {
	case OpPut:
		if op.Object == nil {
			return fmt.Errorf("put of %s/%s without an object", kind, name)
		}
	case OpStatus, OpDelete:
		if cur == nil {
			return fmt.Errorf("%s/%s %w", kind, name, ErrNotFound)
		}
	default:
		return fmt.Errorf("op %q", op.Type)
	}
	if op.UID != 0 && (cur == nil || cur.UID != op.UID) {
		return fmt.Errorf("%w: %s/%s was replaced", ErrConflict, kind, name)
	}
	if op.If != nil {
		have := uint64(0)
		if cur != nil {
			have = cur.Version
		}
		if have != *op.If {
			return fmt.Errorf("%w: %s/%s is at version %d, not %d", ErrConflict, kind, name, have, *op.If)
		}
	}
	return nil
}

func (s *Store) write(index uint64, now time.Time, op *Op) *spec.Object {
	kind, name := op.ref()
	cur := s.objects[kind][name]
	s.kindIdx[kind] = index
	switch op.Type {
	case OpDelete:
		delete(s.objects[kind], name)
		if i, ok := s.find(kind, name); ok {
			s.sorted[kind] = slices.Delete(s.sorted[kind], i, i+1)
		}
		return nil
	case OpStatus:
		o := cur.Clone()
		o.Status = op.Status
		o.Version, o.Updated = index, now
		s.set(o)
		return o
	}
	o := op.Object.Clone()
	o.Version, o.Updated = index, now
	if cur == nil {
		o.UID, o.Created, o.Generation, o.History = index, now, 1, nil
	} else {
		o.UID, o.Created, o.Generation, o.History = cur.UID, cur.Created, cur.Generation, cur.History
		if o.Status == nil {
			o.Status = cur.Status
		}
		if !sameJSON(cur.Spec, o.Spec) {
			o.Generation++
			if historyKinds[kind] {
				h := append([]spec.Revision{{Generation: cur.Generation, Time: cur.Updated, Spec: cur.Spec}}, cur.History...)
				if len(h) > keepHistory {
					h = h[:keepHistory]
				}
				o.History = h
			}
		}
	}
	s.set(o)
	return o
}

func (s *Store) set(o *spec.Object) {
	m := s.objects[o.Kind]
	if m == nil {
		m = map[string]*spec.Object{}
		s.objects[o.Kind] = m
	}
	m[o.Name] = o
	if i, ok := s.find(o.Kind, o.Name); ok {
		s.sorted[o.Kind][i] = o
	} else {
		s.sorted[o.Kind] = slices.Insert(s.sorted[o.Kind], i, o)
	}
}

// find is where name is in its kind's sorted list, or would go.
func (s *Store) find(kind, name string) (int, bool) {
	return slices.BinarySearchFunc(s.sorted[kind], name, func(o *spec.Object, name string) int { return strings.Compare(o.Name, name) })
}

func sameJSON(a, b json.RawMessage) bool {
	if bytes.Equal(a, b) {
		return true
	}
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	xa, _ := json.Marshal(x)
	ya, _ := json.Marshal(y)
	return bytes.Equal(xa, ya)
}

// Get returns an object or nil. Don't change it.
func (s *Store) Get(kind, name string) *spec.Object {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.objects[kind][name]
}

// List returns the objects of a kind that keep passes (all when keep is
// nil), sorted by name, and the kind's index.
func (s *Store) List(kind string, keep func(*spec.Object) bool) ([]*spec.Object, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	all := s.sorted[kind]
	if keep == nil {
		out := make([]*spec.Object, len(all))
		copy(out, all)
		return out, s.kindIdx[kind]
	}
	out := make([]*spec.Object, 0, len(all))
	for _, o := range all {
		if keep(o) {
			out = append(out, o)
		}
	}
	return out, s.kindIdx[kind]
}

// ListKinds returns the requested lists at one applied index. Copy only
// the pointers under the lock: the objects themselves are immutable.
func (s *Store) ListKinds(kinds ...string) (map[string][]*spec.Object, uint64) {
	out := make(map[string][]*spec.Object, len(kinds))
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, kind := range kinds {
		out[kind] = slices.Clone(s.sorted[kind])
	}
	return out, s.index
}

// Index is the last applied index.
func (s *Store) Index() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.index
}

// KindIndex is the index of the last write to any of kinds (any kind when
// none are given).
func (s *Store) KindIndex(kinds ...string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.kindIndex(kinds)
}

func (s *Store) kindIndex(kinds []string) uint64 {
	if len(kinds) == 0 {
		return s.index
	}
	var max uint64
	for _, k := range kinds {
		if s.kindIdx[k] > max {
			max = s.kindIdx[k]
		}
	}
	return max
}

// Wait blocks until a write to one of kinds (any when none) lands after
// index, or ctx ends, and returns the kinds' index.
func (s *Store) Wait(ctx context.Context, index uint64, kinds ...string) uint64 {
	for {
		s.mu.RLock()
		idx, ch := s.kindIndex(kinds), s.changed
		s.mu.RUnlock()
		if idx > index {
			return idx
		}
		select {
		case <-ctx.Done():
			return idx
		case <-ch:
		}
	}
}

// Snapshot is every object, for Raft's log compaction.
type snapshot struct {
	Index   uint64            `json:"index"`
	KindIdx map[string]uint64 `json:"kind_index"`
	Objects []*spec.Object    `json:"objects"`
	KV      []*KV             `json:"kv,omitempty"`
	Leases  []Lease           `json:"leases,omitempty"`
	Events  []ClusterEvent    `json:"events,omitempty"`
	Audit   *AuditPage        `json:"audit,omitempty"`
}

func (s *Store) Snapshot() ([]byte, error) {
	// What's stored is gathered under the lock and put into JSON after
	// it: objects and keys are replaced, never changed, and writes
	// don't wait for the encoding.
	snap := s.gather()
	return json.Marshal(snap)
}

func (s *Store) gather() *snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap := &snapshot{Index: s.index, KindIdx: maps.Clone(s.kindIdx)}
	snap.Events = s.events.list()
	snap.Audit = s.auditPage()
	// The kinds this binary knows, in their order, then any others in the
	// log: a newer server's kind, while a cluster is upgraded one server
	// at a time, has to come back out of this server's snapshot too.
	kinds := slices.Clone(spec.Kinds)
	var others []string
	for kind := range s.objects {
		if !slices.Contains(spec.Kinds, kind) {
			others = append(others, kind)
		}
	}
	sort.Strings(others)
	for _, kind := range append(kinds, others...) {
		snap.Objects = append(snap.Objects, s.sorted[kind]...)
	}
	for _, key := range sortedKeys(s.kv.keys) {
		snap.KV = append(snap.KV, s.kv.keys[key])
	}
	for _, l := range s.kv.leases {
		snap.Leases = append(snap.Leases, *l)
	}
	sort.Slice(snap.Leases, func(i, j int) bool { return snap.Leases[i].ID < snap.Leases[j].ID })
	return snap
}

func (s *Store) Restore(data []byte) error {
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	s.mu.Lock()
	defer func() {
		close(s.changed)
		s.changed = make(chan struct{})
		s.mu.Unlock()
	}()
	s.objects, s.sorted = map[string]map[string]*spec.Object{}, map[string][]*spec.Object{}
	s.index = snap.Index
	s.restoreAudit(snap.Audit)
	s.events = eventRing{}
	for _, e := range snap.Events {
		s.events.add(e)
	}
	s.kindIdx = snap.KindIdx
	if s.kindIdx == nil {
		s.kindIdx = map[string]uint64{}
	}
	// Sorted once at the end, whatever order the snapshot has them in:
	// set would move the rest of a list over for each one out of place.
	for _, o := range snap.Objects {
		m := s.objects[o.Kind]
		if m == nil {
			m = map[string]*spec.Object{}
			s.objects[o.Kind] = m
		}
		m[o.Name] = o
	}
	for kind, m := range s.objects {
		list := make([]*spec.Object, 0, len(m))
		for _, o := range m {
			list = append(list, o)
		}
		slices.SortFunc(list, func(a, b *spec.Object) int { return strings.Compare(a.Name, b.Name) })
		s.sorted[kind] = list
	}
	// Watches can't go back past a snapshot: what happened before it is
	// gone.
	s.kv = kvState{compacted: snap.Index + 1}
	s.kv.init()
	for _, kv := range snap.KV {
		s.kv.keys[string(kv.Key)] = kv
	}
	for _, l := range snap.Leases {
		s.kv.leases[l.ID] = &l
	}
	return nil
}
