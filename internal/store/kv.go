package store

import (
	"bytes"
	"errors"
	"slices"
	"sort"
)

// The KV space is a flat, ordered map of byte keys beside the objects,
// with leases and transactions in the manner of etcd v3, so tools built
// for a key-value DCS (Patroni) can keep their state in the cluster.
// Every write is a Batch with KV set; its Raft index is the revision.

// KV is one key: when it was created and last changed (revisions), how
// many times it was written since, and the lease it goes with.
type KV struct {
	Key     []byte `json:"k"`
	Value   []byte `json:"v,omitempty"`
	Create  uint64 `json:"c"`
	Mod     uint64 `json:"m"`
	Version int64  `json:"n"`
	Lease   int64  `json:"l,omitempty"`
}

// Lease is granted by the leader with a TTL; its keys go when it's
// revoked, which the leader does once nobody kept it alive for TTL.
type Lease struct {
	ID  int64 `json:"id"`
	TTL int64 `json:"ttl"` // seconds
}

// KVOp is the KV part of a batch: one of a transaction, a lease to grant
// or leases to revoke.
type KVOp struct {
	Txn    *Txn    `json:"txn,omitempty"`
	Grant  *Lease  `json:"grant,omitempty"`
	Revoke []int64 `json:"revoke,omitempty"`
}

// Txn runs Success when every Compare holds, Failure otherwise.
type Txn struct {
	Compare []Compare `json:"compare,omitempty"`
	Success []Request `json:"success,omitempty"`
	Failure []Request `json:"failure,omitempty"`
}

// Compare targets and results, as etcd numbers them.
const (
	TargetVersion = 0
	TargetCreate  = 1
	TargetMod     = 2
	TargetValue   = 3
	TargetLease   = 4

	Equal    = 0
	Greater  = 1
	Less     = 2
	NotEqual = 3
)

// Compare checks one key's Target against Value (for TargetValue) or
// Number (revisions, version or lease).
type Compare struct {
	Key    []byte `json:"key"`
	Target int    `json:"target,omitempty"`
	Result int    `json:"result,omitempty"`
	Value  []byte `json:"value,omitempty"`
	Number int64  `json:"number,omitempty"`
}

// Request is one of Range, Put, Delete or a nested Txn.
type Request struct {
	Range  *Range `json:"range,omitempty"`
	Put    *KVPut `json:"put,omitempty"`
	Delete *Range `json:"delete,omitempty"`
	Txn    *Txn   `json:"txn,omitempty"`
}

// Range is Key alone when End is empty, every key from Key on when End is
// "\x00", and [Key, End) otherwise.
type Range struct {
	Key   []byte `json:"key"`
	End   []byte `json:"end,omitempty"`
	Limit int64  `json:"limit,omitempty"`
}

type KVPut struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value,omitempty"`
	Lease int64  `json:"lease,omitempty"`
}

// TxnResult says which branch ran and what each of its requests did.
type TxnResult struct {
	Revision  uint64     `json:"revision"`
	Succeeded bool       `json:"succeeded"`
	Responses []Response `json:"responses,omitempty"`
}

type Response struct {
	Range   *RangeResult `json:"range,omitempty"`
	Put     bool         `json:"put,omitempty"`
	Deleted *int64       `json:"deleted,omitempty"`
	Txn     *TxnResult   `json:"txn,omitempty"`
}

type RangeResult struct {
	KVs   []*KV `json:"kvs,omitempty"`
	Count int64 `json:"count"`
	More  bool  `json:"more,omitempty"`
}

// ErrLeaseNotFound is a put with, or a keepalive of, an unknown lease.
var ErrLeaseNotFound = errors.New("requested lease not found")

// Event is a put or a delete of one key at a revision; a delete's KV has
// only the key and the revision in Mod.
type Event struct {
	Delete bool `json:"delete,omitempty"`
	KV     *KV  `json:"kv"`
}

// keepEvents is how many KV events a store remembers for watches.
const keepEvents = 4096

// kvState is the KV part of the store, under Store.mu.
type kvState struct {
	keys   map[string]*KV
	leases map[int64]*Lease
	events []Event
	// compacted is the first revision events may be missing for.
	compacted uint64
}

func (k *kvState) init() {
	if k.keys == nil {
		k.keys = map[string]*KV{}
		k.leases = map[int64]*Lease{}
	}
}

// applyKV runs op at index. Its result is *TxnResult, *Lease, nil, or an
// error that changed nothing.
func (s *Store) applyKV(index uint64, op *KVOp) any {
	k := &s.kv
	k.init()
	switch {
	case op.Grant != nil:
		if op.Grant.ID <= 0 || op.Grant.TTL <= 0 {
			return errors.New("lease needs an ID and a TTL")
		}
		if k.leases[op.Grant.ID] != nil {
			return errors.New("lease already exists")
		}
		l := *op.Grant
		k.leases[l.ID] = &l
		return &l
	case op.Revoke != nil:
		for _, id := range op.Revoke {
			if k.leases[id] == nil {
				continue
			}
			delete(k.leases, id)
			var gone []*KV
			for _, kv := range k.keys {
				if kv.Lease == id {
					gone = append(gone, kv)
				}
			}
			slices.SortFunc(gone, func(a, b *KV) int { return bytes.Compare(a.Key, b.Key) })
			for _, kv := range gone {
				k.del(index, kv)
			}
		}
		return nil
	case op.Txn != nil:
		if err := k.checkTxn(op.Txn); err != nil {
			return err
		}
		return k.txn(index, op.Txn)
	}
	return errors.New("empty KV op")
}

// checkTxn finds what would fail a branch before any of it runs: a put
// with a lease that isn't there.
func (k *kvState) checkTxn(t *Txn) error {
	reqs := t.Failure
	if k.holds(t.Compare) {
		reqs = t.Success
	}
	for _, r := range reqs {
		switch {
		case r.Put != nil:
			if r.Put.Lease != 0 && k.leases[r.Put.Lease] == nil {
				return ErrLeaseNotFound
			}
			if len(r.Put.Key) == 0 {
				return errors.New("key is not provided")
			}
		case r.Txn != nil:
			if err := k.checkTxn(r.Txn); err != nil {
				return err
			}
		}
	}
	return nil
}

func (k *kvState) holds(cs []Compare) bool {
	for _, c := range cs {
		if !k.compare(c) {
			return false
		}
	}
	return true
}

func (k *kvState) compare(c Compare) bool {
	kv := k.keys[string(c.Key)]
	var r int
	switch c.Target {
	case TargetValue:
		if kv == nil {
			return false
		}
		r = bytes.Compare(kv.Value, c.Value)
	default:
		var have int64
		if kv != nil {
			switch c.Target {
			case TargetVersion:
				have = kv.Version
			case TargetCreate:
				have = int64(kv.Create)
			case TargetMod:
				have = int64(kv.Mod)
			case TargetLease:
				have = kv.Lease
			}
		}
		r = cmp64(have, c.Number)
	}
	switch c.Result {
	case Greater:
		return r > 0
	case Less:
		return r < 0
	case NotEqual:
		return r != 0
	}
	return r == 0
}

func cmp64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (k *kvState) txn(index uint64, t *Txn) *TxnResult {
	res := &TxnResult{Revision: index, Succeeded: k.holds(t.Compare)}
	reqs := t.Failure
	if res.Succeeded {
		reqs = t.Success
	}
	for _, r := range reqs {
		var out Response
		switch {
		case r.Range != nil:
			out.Range = k.rangeOf(r.Range)
		case r.Put != nil:
			k.put(index, r.Put)
			out.Put = true
		case r.Delete != nil:
			var n int64
			for _, kv := range k.rangeOf(&Range{Key: r.Delete.Key, End: r.Delete.End}).KVs {
				k.del(index, kv)
				n++
			}
			out.Deleted = &n
		case r.Txn != nil:
			out.Txn = k.txn(index, r.Txn)
		}
		res.Responses = append(res.Responses, out)
	}
	return res
}

func (k *kvState) put(index uint64, p *KVPut) {
	kv := &KV{Key: bytes.Clone(p.Key), Value: bytes.Clone(p.Value), Create: index, Mod: index, Version: 1, Lease: p.Lease}
	if old := k.keys[string(p.Key)]; old != nil {
		kv.Create, kv.Version = old.Create, old.Version+1
	}
	k.keys[string(p.Key)] = kv
	k.event(Event{KV: kv})
}

func (k *kvState) del(index uint64, kv *KV) {
	delete(k.keys, string(kv.Key))
	k.event(Event{Delete: true, KV: &KV{Key: kv.Key, Mod: index}})
}

func (k *kvState) event(e Event) {
	k.events = append(k.events, e)
	if len(k.events) > keepEvents {
		drop := len(k.events) - keepEvents
		k.compacted = k.events[drop-1].KV.Mod + 1
		// Cut from the front without copying: append moves what's kept
		// to a new array once this one is used up, and the old one goes.
		clear(k.events[:drop])
		k.events = k.events[drop:]
	}
}

// inRange reports whether key is in r.
func inRange(key []byte, r *Range) bool {
	switch {
	case len(r.End) == 0:
		return bytes.Equal(key, r.Key)
	case len(r.End) == 1 && r.End[0] == 0:
		return bytes.Compare(key, r.Key) >= 0
	}
	return bytes.Compare(key, r.Key) >= 0 && bytes.Compare(key, r.End) < 0
}

func (k *kvState) rangeOf(r *Range) *RangeResult {
	out := &RangeResult{}
	if len(r.End) == 0 {
		if kv := k.keys[string(r.Key)]; kv != nil {
			out.KVs, out.Count = []*KV{kv}, 1
		}
		return out
	}
	for _, kv := range k.keys {
		if inRange(kv.Key, r) {
			out.KVs = append(out.KVs, kv)
		}
	}
	slices.SortFunc(out.KVs, func(a, b *KV) int { return bytes.Compare(a.Key, b.Key) })
	out.Count = int64(len(out.KVs))
	if r.Limit > 0 && out.Count > r.Limit {
		out.KVs, out.More = out.KVs[:r.Limit], true
	}
	return out
}

func sortedKeys(m map[string]*KV) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// Range reads keys at the store's current revision, which it returns too.
func (s *Store) Range(r *Range) (*RangeResult, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	k := &s.kv
	if k.keys == nil {
		return &RangeResult{}, s.index
	}
	return k.rangeOf(r), s.index
}

// Lease returns a lease, or nil.
func (s *Store) Lease(id int64) *Lease {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if l := s.kv.leases[id]; l != nil {
		c := *l
		return &c
	}
	return nil
}

// Leases are every lease.
func (s *Store) Leases() []Lease {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Lease, 0, len(s.kv.leases))
	for _, l := range s.kv.leases {
		out = append(out, *l)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Events returns the KV events in r at revision from or later, and the
// store's revision. ok is false when some of them are no longer kept: the
// watcher has to read again.
func (s *Store) Events(r *Range, from uint64) (events []Event, rev uint64, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if from < s.kv.compacted {
		return nil, s.index, false
	}
	// Events are in the order of their revisions.
	all := s.kv.events
	first := sort.Search(len(all), func(i int) bool { return all[i].KV.Mod >= from })
	for _, e := range all[first:] {
		if inRange(e.KV.Key, r) {
			events = append(events, e)
		}
	}
	return events, s.index, true
}

// Compacted is the first revision watches can start at.
func (s *Store) Compacted() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.kv.compacted
}
