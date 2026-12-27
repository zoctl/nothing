package server

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// The etcd v3 gateway: the JSON API etcd serves at /v3/ (the one Patroni's
// etcd3 DCS speaks), kept in the store's KV space. Reads are answered from
// this server's copy, writes go through Raft on the leader, and leases
// expire on the leader. A Secret named in EtcdConfig.Users turns on
// etcd's user and password authentication.

// EtcdConfig is the gateway's.
type EtcdConfig struct {
	// Users names a Secret whose data maps user names to passwords. When
	// empty anyone who reaches the listener may use it.
	Users string
	// Port is the gateway's port on every server, for the member list.
	Port string
}

// etcd error codes (gRPC's) and messages that clients match on.
const (
	codeInvalidArgument    = 3
	codeNotFound           = 5
	codeFailedPrecondition = 9
	codeUnavailable        = 14
	codeUnauthenticated    = 16
)

type etcdErr struct {
	Code int
	Msg  string
}

func (e *etcdErr) Error() string { return e.Msg }

var (
	errLeaseNotFound  = &etcdErr{codeNotFound, "etcdserver: requested lease not found"}
	errUserEmpty      = &etcdErr{codeInvalidArgument, "etcdserver: user name is empty"}
	errAuthFailed     = &etcdErr{codeInvalidArgument, "etcdserver: authentication failed, invalid user ID or password"}
	errAuthNotEnabled = &etcdErr{codeFailedPrecondition, "etcdserver: authentication is not enabled"}
	errInvalidToken   = &etcdErr{codeUnauthenticated, "etcdserver: invalid auth token"}
)

// i64 is an int64 in etcd's JSON: a string, though numbers are taken too.
type i64 int64

func (n i64) MarshalJSON() ([]byte, error) {
	return []byte(`"` + strconv.FormatInt(int64(n), 10) + `"`), nil
}

func (n *i64) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		*n = 0
		return nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	*n = i64(v)
	return err
}

// enum is an etcd enum, by name or number.
type enum string

func (e *enum) UnmarshalJSON(b []byte) error {
	*e = enum(strings.Trim(string(b), `"`))
	return nil
}

func (e enum) is(name string, num int) bool {
	return string(e) == name || string(e) == strconv.Itoa(num)
}

type etcdHeader struct {
	ClusterID i64 `json:"cluster_id"`
	MemberID  i64 `json:"member_id"`
	Revision  i64 `json:"revision"`
	RaftTerm  i64 `json:"raft_term"`
}

type etcdKV struct {
	Key            []byte `json:"key"`
	CreateRevision i64    `json:"create_revision"`
	ModRevision    i64    `json:"mod_revision"`
	Version        i64    `json:"version"`
	Value          []byte `json:"value,omitempty"`
	Lease          i64    `json:"lease,omitempty"`
}

func toEtcd(kv *store.KV) *etcdKV {
	return &etcdKV{Key: kv.Key, Value: kv.Value, CreateRevision: i64(kv.Create), ModRevision: i64(kv.Mod),
		Version: i64(kv.Version), Lease: i64(kv.Lease)}
}

type etcdRange struct {
	Key          []byte `json:"key"`
	RangeEnd     []byte `json:"range_end"`
	Limit        i64    `json:"limit"`
	Serializable bool   `json:"serializable"`
	KeysOnly     bool   `json:"keys_only"`
	CountOnly    bool   `json:"count_only"`
}

func (r *etcdRange) store() *store.Range {
	return &store.Range{Key: r.Key, End: r.RangeEnd, Limit: int64(r.Limit)}
}

type etcdPut struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
	Lease i64    `json:"lease"`
}

type etcdCompare struct {
	Key            []byte `json:"key"`
	Target         enum   `json:"target"`
	Result         enum   `json:"result"`
	Version        i64    `json:"version"`
	CreateRevision i64    `json:"create_revision"`
	ModRevision    i64    `json:"mod_revision"`
	Value          []byte `json:"value"`
	Lease          i64    `json:"lease"`
}

type etcdRequest struct {
	Range  *etcdRange `json:"request_range,omitempty"`
	Put    *etcdPut   `json:"request_put,omitempty"`
	Delete *etcdRange `json:"request_delete_range,omitempty"`
	Txn    *etcdTxn   `json:"request_txn,omitempty"`
}

type etcdTxn struct {
	Compare []etcdCompare `json:"compare"`
	Success []etcdRequest `json:"success"`
	Failure []etcdRequest `json:"failure"`
}

func (t *etcdTxn) store() (*store.Txn, error) {
	out := &store.Txn{}
	for _, c := range t.Compare {
		sc := store.Compare{Key: c.Key}
		switch {
		case c.Target.is("VERSION", 0) || c.Target == "":
			sc.Target, sc.Number = store.TargetVersion, int64(c.Version)
		case c.Target.is("CREATE", 1):
			sc.Target, sc.Number = store.TargetCreate, int64(c.CreateRevision)
		case c.Target.is("MOD", 2):
			sc.Target, sc.Number = store.TargetMod, int64(c.ModRevision)
		case c.Target.is("VALUE", 3):
			sc.Target, sc.Value = store.TargetValue, c.Value
		case c.Target.is("LEASE", 4):
			sc.Target, sc.Number = store.TargetLease, int64(c.Lease)
		default:
			return nil, &etcdErr{codeInvalidArgument, fmt.Sprintf("compare target %q", c.Target)}
		}
		switch {
		case c.Result.is("EQUAL", 0) || c.Result == "":
			sc.Result = store.Equal
		case c.Result.is("GREATER", 1):
			sc.Result = store.Greater
		case c.Result.is("LESS", 2):
			sc.Result = store.Less
		case c.Result.is("NOT_EQUAL", 3):
			sc.Result = store.NotEqual
		default:
			return nil, &etcdErr{codeInvalidArgument, fmt.Sprintf("compare result %q", c.Result)}
		}
		out.Compare = append(out.Compare, sc)
	}
	var err error
	if out.Success, err = storeRequests(t.Success); err != nil {
		return nil, err
	}
	out.Failure, err = storeRequests(t.Failure)
	return out, err
}

func storeRequests(rs []etcdRequest) ([]store.Request, error) {
	var out []store.Request
	for _, r := range rs {
		var sr store.Request
		switch {
		case r.Range != nil:
			sr.Range = r.Range.store()
		case r.Put != nil:
			sr.Put = &store.KVPut{Key: r.Put.Key, Value: r.Put.Value, Lease: int64(r.Put.Lease)}
		case r.Delete != nil:
			sr.Delete = r.Delete.store()
		case r.Txn != nil:
			t, err := r.Txn.store()
			if err != nil {
				return nil, err
			}
			sr.Txn = t
		default:
			return nil, &etcdErr{codeInvalidArgument, "empty request"}
		}
		out = append(out, sr)
	}
	return out, nil
}

// EtcdHandler serves the gateway; the agent gives it its own listener.
func (s *Server) EtcdHandler(cfg EtcdConfig) http.Handler {
	g := &gateway{s: s, cfg: cfg}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /version", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 0, map[string]string{"etcdserver": "3.5.0", "etcdcluster": "3.5.0"})
	})
	mux.HandleFunc("POST /v3/auth/authenticate", g.authenticate)
	for path, h := range map[string]func(*http.Request) (any, error){
		"kv/range":            g.rangeKV,
		"kv/put":              g.put,
		"kv/deleterange":      g.deleteRange,
		"kv/txn":              g.txn,
		"lease/grant":         g.grant,
		"lease/keepalive":     g.keepalive,
		"lease/revoke":        g.revoke,
		"kv/lease/revoke":     g.revoke,
		"lease/timetolive":    g.timeToLive,
		"kv/lease/timetolive": g.timeToLive,
	} {
		mux.HandleFunc("POST /v3/"+path, g.call(h))
	}
	// Like etcd, these answer without a token: Patroni lists the members
	// before it authenticates.
	for path, h := range map[string]func(*http.Request) (any, error){
		"cluster/member/list": g.members,
		"maintenance/status":  g.status,
	} {
		mux.HandleFunc("POST /v3/"+path, g.open(h))
	}
	mux.HandleFunc("POST /v3/watch", g.watch)
	return mux
}

type gateway struct {
	s   *Server
	cfg EtcdConfig
}

func (g *gateway) header() etcdHeader {
	st := g.s.raft.Status()
	return etcdHeader{ClusterID: 0x6e6f7468, MemberID: i64(memberID(g.s.cfg.ID)), Revision: i64(g.s.store.Index()), RaftTerm: i64(st.Term)}
}

func memberID(id string) int64 {
	h := sha256.Sum256([]byte(id))
	return int64(binary.BigEndian.Uint64(h[:]) & math.MaxInt64)
}

func writeEtcdErr(w http.ResponseWriter, err error) {
	var e *etcdErr
	if !errors.As(err, &e) {
		switch {
		case errors.Is(err, store.ErrLeaseNotFound):
			e = errLeaseNotFound
		case errors.Is(err, context.DeadlineExceeded), strings.Contains(err.Error(), "leader"):
			e = &etcdErr{codeUnavailable, "etcdserver: request timed out"}
		default:
			e = &etcdErr{codeInvalidArgument, err.Error()}
		}
	}
	status := http.StatusBadRequest
	switch e.Code {
	case codeNotFound:
		status = http.StatusNotFound
	case codeUnavailable:
		status = http.StatusServiceUnavailable
	case codeUnauthenticated:
		status = http.StatusUnauthorized
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"error": e.Msg, "message": e.Msg, "code": e.Code})
}

// userToken is the token authenticate hands a user: the same on every
// server, no good without the cluster token, and good only while the
// user's password is the one it was given for.
func (g *gateway) userToken(user, password string) string {
	m := hmac.New(sha256.New, []byte(g.s.cfg.Token))
	m.Write([]byte("etcd user\x00" + user + "\x00" + password))
	return user + "." + hex.EncodeToString(m.Sum(nil))
}

func (g *gateway) users() (map[string]string, error) {
	if g.s.tenants.reservedSecret(g.cfg.Users) {
		return nil, fmt.Errorf("isolated Secret cannot authenticate etcd users")
	}
	o := g.s.store.Get(spec.KindSecret, g.cfg.Users)
	if o == nil {
		return nil, fmt.Errorf("secret %s for the etcd users isn't there", g.cfg.Users)
	}
	sec, err := g.s.openSecret(o, true)
	if err != nil {
		return nil, err
	}
	var sp spec.SecretSpec
	if err := json.Unmarshal(sec.Spec, &sp); err != nil {
		return nil, err
	}
	return sp.Data, nil
}

func (g *gateway) authenticate(w http.ResponseWriter, r *http.Request) {
	if g.cfg.Users == "" {
		writeEtcdErr(w, errAuthNotEnabled)
		return
	}
	var req struct {
		Name     string `json:"name"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
		writeEtcdErr(w, err)
		return
	}
	users, err := g.users()
	if err != nil {
		writeEtcdErr(w, &etcdErr{codeUnavailable, err.Error()})
		return
	}
	want, ok := users[req.Name]
	if !ok || subtle.ConstantTimeCompare([]byte(want), []byte(req.Password)) != 1 {
		writeEtcdErr(w, errAuthFailed)
		return
	}
	writeJSON(w, 0, map[string]any{"header": g.header(), "token": g.userToken(req.Name, want)})
}

func (g *gateway) allowed(r *http.Request) error {
	if g.cfg.Users == "" {
		return nil
	}
	tok := r.Header.Get("Authorization")
	if tok == "" {
		return errUserEmpty
	}
	// The name is all but the last part: names may have dots, the hex
	// after them has none.
	i := strings.LastIndexByte(tok, '.')
	if i < 0 {
		return errInvalidToken
	}
	user := tok[:i]
	users, err := g.users()
	if err != nil {
		return &etcdErr{codeUnavailable, err.Error()}
	}
	password, ok := users[user] // not there: the user went
	if subtle.ConstantTimeCompare([]byte(tok), []byte(g.userToken(user, password))) != 1 || !ok {
		return errInvalidToken
	}
	return nil
}

// errBehind is what a server that has just started answers until it has
// caught up: its keys are as old as its last snapshot, and a leader key
// from then names whoever led then.
var errBehind = &etcdErr{codeUnavailable, "etcdserver: not caught up after its start"}

func (g *gateway) call(h func(*http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !g.s.raft.CaughtUp() {
			writeEtcdErr(w, errBehind)
			return
		}
		if err := g.allowed(r); err != nil {
			writeEtcdErr(w, err)
			return
		}
		out, err := h(r)
		if err != nil {
			writeEtcdErr(w, err)
			return
		}
		writeJSON(w, 0, out)
	}
}

func (g *gateway) open(h func(*http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		out, err := h(r)
		if err != nil {
			writeEtcdErr(w, err)
			return
		}
		writeJSON(w, 0, out)
	}
}

func decode(r *http.Request, v any) error {
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(v); err != nil && !errors.Is(err, io.EOF) {
		return &etcdErr{codeInvalidArgument, "bad request: " + err.Error()}
	}
	return nil
}

func (g *gateway) rangeKV(r *http.Request) (any, error) {
	var req etcdRange
	if err := decode(r, &req); err != nil {
		return nil, err
	}
	res, _ := g.s.store.Range(req.store())
	return g.rangeOut(res, req.KeysOnly, req.CountOnly), nil
}

func (g *gateway) rangeOut(res *store.RangeResult, keysOnly, countOnly bool) map[string]any {
	out := map[string]any{"header": g.header(), "count": i64(res.Count)}
	if res.More {
		out["more"] = true
	}
	if !countOnly {
		kvs := make([]*etcdKV, 0, len(res.KVs))
		for _, kv := range res.KVs {
			e := toEtcd(kv)
			if keysOnly {
				e.Value = nil
			}
			kvs = append(kvs, e)
		}
		if len(kvs) > 0 {
			out["kvs"] = kvs
		}
	}
	return out
}

func (g *gateway) put(r *http.Request) (any, error) {
	var req etcdPut
	if err := decode(r, &req); err != nil {
		return nil, err
	}
	if _, err := g.s.kvWrite(r.Context(), &store.KVOp{Txn: &store.Txn{Success: []store.Request{
		{Put: &store.KVPut{Key: req.Key, Value: req.Value, Lease: int64(req.Lease)}}}}}); err != nil {
		return nil, err
	}
	return map[string]any{"header": g.header()}, nil
}

func (g *gateway) deleteRange(r *http.Request) (any, error) {
	var req etcdRange
	if err := decode(r, &req); err != nil {
		return nil, err
	}
	res, err := g.s.kvWrite(r.Context(), &store.KVOp{Txn: &store.Txn{Success: []store.Request{{Delete: req.store()}}}})
	if err != nil {
		return nil, err
	}
	return map[string]any{"header": g.header(), "deleted": i64(*res.Txn.Responses[0].Deleted)}, nil
}

func (g *gateway) txn(r *http.Request) (any, error) {
	var req etcdTxn
	if err := decode(r, &req); err != nil {
		return nil, err
	}
	t, err := req.store()
	if err != nil {
		return nil, err
	}
	res, err := g.s.kvWrite(r.Context(), &store.KVOp{Txn: t})
	if err != nil {
		return nil, err
	}
	return g.txnOut(res.Txn), nil
}

func (g *gateway) txnOut(t *store.TxnResult) map[string]any {
	h := g.header()
	out := map[string]any{"header": h, "succeeded": t.Succeeded}
	var rs []map[string]any
	for _, r := range t.Responses {
		switch {
		case r.Range != nil:
			rs = append(rs, map[string]any{"response_range": g.rangeOut(r.Range, false, false)})
		case r.Put:
			rs = append(rs, map[string]any{"response_put": map[string]any{"header": h}})
		case r.Deleted != nil:
			rs = append(rs, map[string]any{"response_delete_range": map[string]any{"header": h, "deleted": i64(*r.Deleted)}})
		case r.Txn != nil:
			rs = append(rs, map[string]any{"response_txn": g.txnOut(r.Txn)})
		}
	}
	if rs != nil {
		out["responses"] = rs
	}
	return out
}

func (g *gateway) grant(r *http.Request) (any, error) {
	var req struct {
		TTL i64 `json:"TTL"`
		ID  i64 `json:"ID"`
	}
	if err := decode(r, &req); err != nil {
		return nil, err
	}
	if req.TTL <= 0 {
		return nil, &etcdErr{codeInvalidArgument, "etcdserver: lease TTL must be positive"}
	}
	id := int64(req.ID)
	if id == 0 {
		var b [8]byte
		rand.Read(b[:])
		id = int64(binary.BigEndian.Uint64(b[:])&math.MaxInt64) | 1
	}
	if _, err := g.s.kvWrite(r.Context(), &store.KVOp{Grant: &store.Lease{ID: id, TTL: int64(req.TTL)}}); err != nil {
		return nil, err
	}
	return map[string]any{"header": g.header(), "ID": i64(id), "TTL": req.TTL}, nil
}

func (g *gateway) keepalive(r *http.Request) (any, error) {
	var req struct {
		ID i64 `json:"ID"`
	}
	if err := decode(r, &req); err != nil {
		return nil, err
	}
	ttl, err := g.s.keepalive(r.Context(), int64(req.ID))
	if err != nil {
		return nil, err
	}
	res := map[string]any{"header": g.header(), "ID": req.ID}
	if ttl > 0 {
		res["TTL"] = i64(ttl)
	}
	return map[string]any{"result": res}, nil
}

func (g *gateway) revoke(r *http.Request) (any, error) {
	var req struct {
		ID i64 `json:"ID"`
	}
	if err := decode(r, &req); err != nil {
		return nil, err
	}
	if g.s.store.Lease(int64(req.ID)) == nil {
		return nil, errLeaseNotFound
	}
	if _, err := g.s.kvWrite(r.Context(), &store.KVOp{Revoke: []int64{int64(req.ID)}}); err != nil {
		return nil, err
	}
	return map[string]any{"header": g.header()}, nil
}

func (g *gateway) timeToLive(r *http.Request) (any, error) {
	var req struct {
		ID i64 `json:"ID"`
	}
	if err := decode(r, &req); err != nil {
		return nil, err
	}
	l := g.s.store.Lease(int64(req.ID))
	if l == nil {
		return map[string]any{"header": g.header(), "ID": req.ID, "TTL": i64(-1)}, nil
	}
	return map[string]any{"header": g.header(), "ID": req.ID, "TTL": i64(l.TTL), "grantedTTL": i64(l.TTL)}, nil
}

// members lists every Raft server with Port, the way etcd lists its
// members. When only some servers serve the gateway, clients should keep to
// the hosts they're given (Patroni's etcd3 use_proxies).
func (g *gateway) members(r *http.Request) (any, error) {
	var ms []map[string]any
	for _, p := range g.s.raft.Peers() {
		host, _, err := net.SplitHostPort(p)
		if err != nil {
			continue
		}
		m := map[string]any{"ID": i64(memberID(p)), "name": p}
		if g.cfg.Port != "" {
			m["clientURLs"] = []string{g.s.cfg.Scheme + "://" + net.JoinHostPort(host, g.cfg.Port)}
		}
		ms = append(ms, m)
	}
	return map[string]any{"header": g.header(), "members": ms}, nil
}

func (g *gateway) status(r *http.Request) (any, error) {
	st := g.s.raft.Status()
	return map[string]any{"header": g.header(), "version": "3.5.0", "leader": i64(memberID(st.Leader)),
		"raftIndex": i64(st.Commit), "raftTerm": i64(st.Term)}, nil
}

// watch streams the events of one range, as etcd's gateway does: one JSON
// object per message, the first saying it was created.
func (g *gateway) watch(w http.ResponseWriter, r *http.Request) {
	if !g.s.raft.CaughtUp() {
		writeEtcdErr(w, errBehind)
		return
	}
	if err := g.allowed(r); err != nil {
		writeEtcdErr(w, err)
		return
	}
	var req struct {
		Create *struct {
			etcdRange
			StartRevision i64    `json:"start_revision"`
			Filters       []enum `json:"filters"`
			PrevKV        bool   `json:"prev_kv"`
		} `json:"create_request"`
	}
	if err := decode(r, &req); err != nil || req.Create == nil {
		writeEtcdErr(w, &etcdErr{codeInvalidArgument, "want a create_request"})
		return
	}
	rng := req.Create.store()
	var noPut, noDelete bool
	for _, f := range req.Create.Filters {
		noPut = noPut || f.is("NOPUT", 0)
		noDelete = noDelete || f.is("NODELETE", 1)
	}
	w.Header().Set("Content-Type", "application/json")
	rc := http.NewResponseController(w)
	enc := json.NewEncoder(w)
	send := func(res map[string]any) bool {
		if enc.Encode(map[string]any{"result": res}) != nil {
			return false
		}
		return rc.Flush() == nil
	}
	from := uint64(req.Create.StartRevision)
	if from == 0 {
		from = g.s.store.Index() + 1
	}
	if !send(map[string]any{"header": g.header(), "created": true}) {
		return
	}
	ctx := r.Context()
	for {
		events, rev, ok := g.s.store.Events(rng, from)
		if !ok {
			send(map[string]any{"header": g.header(), "canceled": true,
				"compact_revision": i64(g.s.store.Compacted()), "cancel_reason": "mvcc: required revision has been compacted"})
			return
		}
		var out []map[string]any
		for _, e := range events {
			if e.Delete && noDelete || !e.Delete && noPut {
				continue
			}
			ev := map[string]any{"kv": toEtcd(e.KV)}
			if e.Delete {
				ev["type"] = "DELETE"
				ev["kv"] = map[string]any{"key": e.KV.Key, "mod_revision": i64(e.KV.Mod)}
			}
			out = append(out, ev)
		}
		if len(out) > 0 {
			h := g.header()
			h.Revision = i64(rev)
			if !send(map[string]any{"header": h, "events": out}) {
				return
			}
		}
		from = rev + 1
		wait, cancel := context.WithTimeout(ctx, time.Minute)
		g.s.store.Wait(wait, rev)
		cancel()
		if ctx.Err() != nil {
			return
		}
	}
}

// kvResult is a KV write's outcome, as the leader sends it to a follower.
type kvResult struct {
	Txn   *store.TxnResult `json:"txn,omitempty"`
	Lease *store.Lease     `json:"lease,omitempty"`
	// Index is the leader's state index with the write in it.
	Index uint64 `json:"index,omitempty"`
}

// catchUp is how long a follower's gateway waits for a write it passed on
// to reach its own copy.
const catchUp = 2 * time.Second

// kvWrite applies op through Raft, here on the leader or by asking it.
func (s *Server) kvWrite(ctx context.Context, op *store.KVOp) (*kvResult, error) {
	if !s.raft.IsLeader() {
		var res kvResult
		if err := s.toLeader(ctx, "/v1/kv", op, &res); err != nil {
			return nil, err
		}
		// Reads are answered from this server's copy: wait for the write
		// to be in it, so whoever wrote it reads it back here.
		if res.Index > 0 {
			wait, cancel := context.WithTimeout(ctx, catchUp)
			s.store.Wait(wait, res.Index-1)
			cancel()
		}
		return &res, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	b := &store.Batch{KV: op, Time: time.Now().UTC()}
	if s.cfg.Audit {
		b.Audit = "kv"
	}
	v, err := s.raft.Apply(ctx, store.Encode(b))
	if err != nil {
		return nil, err
	}
	res := &kvResult{Index: s.store.Index()}
	switch v := v.(type) {
	case error:
		return nil, v
	case *store.TxnResult:
		res.Txn, res.Index = v, v.Revision
	case *store.Lease:
		s.leaseSeen(v.ID)
		res.Lease = v
	}
	return res, nil
}

// toLeader posts in to the leader's path.
func (s *Server) toLeader(ctx context.Context, path string, in, out any) error {
	leader := s.raft.Leader()
	if leader == "" || leader == s.cfg.ID {
		return errors.New("no leader yet")
	}
	c := &api.Client{Addrs: []string{s.cfg.Scheme + "://" + leader}, HTTP: s.cfg.HTTP, Token: s.cfg.Token}
	err := c.Do(ctx, http.MethodPost, path, in, out)
	var ae *api.Error
	if errors.As(err, &ae) {
		switch {
		case strings.Contains(ae.Message, store.ErrLeaseNotFound.Error()):
			return errLeaseNotFound
		case ae.Status >= 500:
			return &etcdErr{codeUnavailable, "etcdserver: request timed out"}
		}
		return &etcdErr{codeInvalidArgument, ae.Message}
	}
	return err
}

// keepalive renews a lease on the leader and returns its TTL, or 0 when
// it's gone.
func (s *Server) keepalive(ctx context.Context, id int64) (int64, error) {
	if !s.raft.IsLeader() {
		var res struct {
			TTL int64 `json:"ttl"`
		}
		err := s.toLeader(ctx, "/v1/kv/keepalive", map[string]int64{"id": id}, &res)
		return res.TTL, err
	}
	l := s.store.Lease(id)
	if l == nil {
		return 0, nil
	}
	s.leaseSeen(id)
	return l.TTL, nil
}

func (s *Server) leaseSeen(id int64) {
	s.mu.Lock()
	s.leases[id] = time.Now()
	s.mu.Unlock()
}

// expireLeases revokes, on the leader, leases nobody kept alive.
func (s *Server) expireLeases(ctx context.Context, fresh bool) {
	now := time.Now()
	var dead []int64
	s.mu.Lock()
	if fresh { // a new leader gives every lease a full TTL
		s.leases = map[int64]time.Time{}
	}
	// Only the leases there are: one revoked by its holder leaves nothing
	// behind here. A dead one stays until its revoke is in, so a revoke
	// that fails is tried again next time instead of after another TTL.
	live := make(map[int64]time.Time, len(s.leases))
	for _, l := range s.store.Leases() {
		seen, ok := s.leases[l.ID]
		if !ok {
			seen = now
		}
		live[l.ID] = seen
		if now.Sub(seen) > time.Duration(l.TTL)*time.Second {
			dead = append(dead, l.ID)
		}
	}
	s.leases = live
	s.mu.Unlock()
	if len(dead) > 0 {
		if _, err := s.kvWrite(ctx, &store.KVOp{Revoke: dead}); err != nil {
			s.cfg.Logf("kv: revoking %d leases: %v", len(dead), err)
		}
	}
}

func (s *Server) handleKV(w http.ResponseWriter, r *http.Request) {
	var op store.KVOp
	if err := json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&op); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	res, err := s.kvWrite(r.Context(), &op)
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	writeJSON(w, 0, res)
}

func (s *Server) handleKeepalive(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID int64 `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	ttl, err := s.keepalive(r.Context(), req.ID)
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	writeJSON(w, 0, map[string]int64{"ttl": ttl})
}
