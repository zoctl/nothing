package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/raft"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

// Handler is the server's API, behind Auth:
//
//	POST   /v1/apply                         YAML or JSON objects; ?dry=1 only says what would change
//	GET    /v1/objects/{kind}                ?selector=a=b&index=&wait=
//	GET    /v1/objects/{kind}/{name}         ?reveal=1 shows a Secret's values
//	DELETE /v1/objects/{kind}/{name}
//	POST   /v1/objects/{kind}/{name}/rollback?generation=N (the one before when empty)
//	POST   /v1/objects/{kind}/{name}/restore/{uid}/{version}/{generation}  a reviewed rollback
//	POST   /v1/stage                        prepare a build Service or attach it as a canary
//	GET    /v1/canary/{name}/{uid}/{generation}  check one staged Route on the leader
//	GET    /v1/rotation/{name}/{version}     count task launches for one Secret version
//	POST   /v1/nodes/{name}/spec             {"unschedulable":true,"drain":true}
//	POST   /v1/nodes/{name}/gc               ?dry=1&older=24h: the node's gc, now (node.GCReport)
//	POST   /v1/nodes/{name}/heartbeat        agents
//	POST   /v1/nodes/{name}/status           agents: instance statuses
//	GET    /v1/watch?kinds=A,B&index=&wait=  agents: everything of those kinds, Secrets open;
//	                                         unchanged=1 for no objects when nothing is new,
//	                                         delta=1 for only the ones written since index
//	POST   /v1/schedules/{name}/run          a run now
//	POST   /v1/workflows/{name}/push        start a pinned build with a Git commit
//	POST   /v1/workflows/{name}/run         start with caller inputs
//	POST   /v1/workflows/{name}/run/{uid}/{version}  start once with reviewed defaults
//	GET    /v1/instances/{name}/logs         ?run=&tail=&follow=1, from the node
//	GET    /v1/top                           every node's CPU, memory and instances, from the agents
//	GET    /v1/status                        Raft
//	GET    /v1/upgrade/status                Node reports with current leader heartbeat evidence
//	GET    /v1/metrics                       Raft and the cluster's objects, for Prometheus
//	GET    /v1/targets                       Prometheus HTTP service discovery
//	POST   /v1/raft/join                     {"id":"host:port"} adds a server once it caught up
//	POST   /v1/raft/remove                   {"id":"host:port"} takes one out
//	POST   /v1/certificates                  {"request":"PEM","days":N} signed by the CA in the Secret cluster-ca
//	POST   /v1/kv                            a KV write (store.KVOp), for the etcd gateway
//	POST   /v1/kv/keepalive                  {"id":N} renews a KV lease
//	POST   /v1/raft/...                      Raft between servers
//
// Writes on a follower go to the leader. Objects, watches, logs and top
// are read where they're asked, and a server that has just started
// answers them 503 until it has caught up (read).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.raft.Register(mux)
	write := func(h http.HandlerFunc) http.HandlerFunc { return s.onLeader(h) }
	mux.HandleFunc("POST /v1/apply", write(s.handleApply))
	mux.HandleFunc("POST /v1/namespaces/{namespace}/apply", s.inNamespace(write(s.handleApply)))
	mux.HandleFunc("GET /v1/namespaces/{namespace}/objects/{kind}", s.inNamespace(s.read(s.handleList)))
	mux.HandleFunc("GET /v1/namespaces/{namespace}/objects/{kind}/{name}", s.inNamespace(s.read(s.handleGet)))
	mux.HandleFunc("POST "+scalePrefix+"{namespace}/{name}/{uid}/{version}/{replicas}", write(s.handleScale))
	mux.HandleFunc("POST "+deployPrefix+"{namespace}/{name}/{uid}/{version}/{digest}", write(s.handleDeploy))
	mux.HandleFunc("POST /v1/apply-checked", write(s.handleApply))
	mux.HandleFunc("POST "+PreviewPath, s.handlePreview(s.handleCreatePreview))
	mux.HandleFunc("POST "+ClosePreviewPath, s.handlePreview(s.handleClosePreview))
	mux.HandleFunc("POST "+StagePath, s.handleStage)
	mux.HandleFunc("POST "+StagePath+"/{deployment}", s.handleStage)
	mux.HandleFunc("POST "+PreemptPath, s.handlePreempt)
	mux.HandleFunc("GET /v1/objects/{kind}", s.read(s.handleList))
	mux.HandleFunc("GET /v1/objects/{kind}/{name}", s.read(s.handleGet))
	mux.HandleFunc("DELETE /v1/objects/{kind}/{name}", write(s.handleDelete))
	mux.HandleFunc("POST /v1/objects/{kind}/{name}/rollback", write(s.handleRollback))
	mux.HandleFunc("POST /v1/routes/{name}/promote/{version}/{weight}", write(s.handlePromote))
	// A distinct path makes older servers reject a conditional rollback.
	mux.HandleFunc("POST /v1/objects/{kind}/{name}/restore/{uid}/{version}/{generation}", write(s.handleRollback))
	mux.HandleFunc("POST /v1/objects/{kind}/{name}/rollback/{uid}/{over}", write(s.handleRollback))
	mux.HandleFunc("POST /v1/nodes/{name}/spec", write(s.handleNodeSpec))
	mux.HandleFunc("POST /v1/nodes/{name}/gc", s.read(s.handleNodeGC))
	mux.HandleFunc("POST /v1/nodes/{name}/heartbeat", write(s.handleHeartbeat))
	mux.HandleFunc("POST /v1/nodes/{name}/status", write(s.handleStatus))
	// A rebooted node must not launch jobs or movable services from a
	// partitioned follower's last view. Scoped workers already use the leader.
	watch := s.read(s.handleWatch)
	bootstrap := s.onLeader(func(w http.ResponseWriter, r *http.Request) {
		if !s.raft.Ready() {
			writeErr(w, http.StatusServiceUnavailable, errStarting)
			return
		}
		watch(w, r)
	})
	mux.HandleFunc("GET /v1/watch", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("bootstrap") == "1" {
			bootstrap(w, r)
			return
		}
		watch(w, r)
	})
	mux.HandleFunc("POST /v1/schedules/{name}/run", write(s.handleRunSchedule))
	mux.HandleFunc("POST /v1/workflows/{name}/push", write(s.handlePush))
	mux.HandleFunc("POST /v1/workflows/{name}/run", write(s.handleRunWorkflow))
	mux.HandleFunc("POST /v1/workflows/{name}/run/{uid}/{version}", write(s.handleCheckedRun))
	mux.HandleFunc("POST /v1/runs/{name}/{action}", write(s.handleRunAction))
	worker := s.onLeader(s.quorumRead(s.handleRunWorker))
	const claim = "/v1/runs/{name}/{uid}/worker/{worker}"
	mux.HandleFunc("GET "+claim, worker)
	mux.HandleFunc("POST "+claim, worker)
	mux.HandleFunc("POST "+claim+"/abort", worker)
	mux.HandleFunc("POST /v1/jobs/{name}/cancel", write(s.handleCancelJob))
	mux.HandleFunc("GET /v1/instances/{name}/logs", s.read(s.handleLogs))
	mux.HandleFunc("GET /v1/top", s.read(s.handleTop))
	mux.HandleFunc("GET /v1/events", s.read(s.handleEvents))
	mux.HandleFunc("GET /v1/audit", s.onLeader(s.quorumRead(s.handleAudit)))
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, r *http.Request) {
		st := s.raft.Status()
		var ids map[string]string
		if s.cfg.RaftEvents || s.cfg.Audit {
			ids = make(map[string]string, len(st.Peers))
			for _, p := range st.Peers {
				ids[p] = strconv.FormatInt(memberID(p), 10)
			}
		}
		writeJSON(w, s.store.Index(), struct {
			raft.Status
			MemberIDs map[string]string `json:"memberIDs,omitempty"`
		}{st, ids})
	})
	mux.HandleFunc("GET "+upgradePath, s.onLeader(s.quorumRead(s.handleUpgradeStatus)))
	trial := s.onLeader(s.quorumRead(s.handleTrialCheck))
	mux.HandleFunc("GET /v1/upgrade/trial/{name}", func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || !s.delegationTLS() || !s.adminBearer(r) {
			writeErr(w, 403, errors.New("supervisor trial requires the cluster token and HTTPS without plain fallback"))
			return
		}
		trial(w, r)
	})
	mux.HandleFunc("GET /v1/canary/{name}/{uid}/{generation}", s.onLeader(s.quorumRead(s.handleCanaryCheck)))
	mux.HandleFunc("GET /v1/rotation/{name}/{version}", s.onLeader(s.quorumRead(s.handleRotation)))
	mux.HandleFunc("GET /v1/metrics", s.handleMetrics)
	mux.HandleFunc("GET /v1/targets", s.handleTargets)
	mux.HandleFunc("POST /v1/snapshot", s.handleOnlineSnapshot)
	mux.HandleFunc("POST /v1/raft/join", write(s.member(s.AddServer)))
	mux.HandleFunc("POST /v1/raft/remove", write(s.member(s.RemoveServer)))
	mux.HandleFunc("POST /v1/certificates", s.handleCertificate)
	mux.HandleFunc("POST /v1/kv", write(s.handleKV))
	mux.HandleFunc("POST /v1/kv/keepalive", write(s.handleKeepalive))
	return mux
}

func (s *Server) member(change func(context.Context, string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil || req.ID == "" {
			writeErr(w, http.StatusBadRequest, errors.New(`want {"id":"host:port"}`))
			return
		}
		if err := change(r.Context(), req.ID); err != nil {
			writeErr(w, http.StatusConflict, err)
			return
		}
		writeJSON(w, 0, s.raft.Status())
	}
}

func writeJSON(w http.ResponseWriter, index uint64, v any) {
	w.Header().Set("Content-Type", "application/json")
	if index > 0 {
		w.Header().Set("X-Nothing-Index", strconv.FormatUint(index, 10))
	}
	json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}

// errCode maps an error to its HTTP status.
func errCode(err error) int {
	switch {
	case errors.Is(err, store.ErrConflict):
		return http.StatusConflict
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrClosed),
		errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable
	}
	return http.StatusBadRequest
}

// onLeader runs h here on the leader and sends the request to the leader
// otherwise.
func (s *Server) onLeader(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, promotion := r.Context().Value(promotionKey{}).(promotionGrant)
		observer, _ := r.Context().Value(leaderObserverKey{}).(observerBearer)
		if (promotion || observer != "") && !s.delegationTLS() {
			writeErr(w, http.StatusForbidden, errors.New("delegated requests require HTTPS servers"))
			return
		}
		if s.raft.IsLeader() {
			h(w, r)
			return
		}
		leader := s.raft.Leader()
		if leader == "" || leader == s.cfg.ID || r.Header.Get("X-Nothing-Forwarded") != "" {
			writeErr(w, http.StatusServiceUnavailable, errors.New("no leader yet"))
			return
		}
		target := &url.URL{Scheme: s.cfg.Scheme, Host: leader}
		proxy := &httputil.ReverseProxy{
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(target)
				pr.Out.Header.Set("X-Nothing-Forwarded", s.cfg.ID)
				if observer != "" {
					pr.Out.Header.Set("Authorization", string(observer))
				}
			},
			Transport: s.cfg.HTTP.Transport,
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
				if observer != "" {
					writeErr(w, http.StatusBadGateway, errors.New("observer leader unavailable"))
					return
				}
				writeErr(w, http.StatusBadGateway, fmt.Errorf("leader %s: %v", leader, err))
			},
		}
		proxy.ServeHTTP(w, r)
	}
}

var errStarting = errors.New("this server has just started and is still reading its log")

// read runs h once this server holds what was committed before it started
// (raft's CaughtUp). Until then its objects are the ones of its last
// snapshot, which can be thousands of writes old: an agent that started
// with its server took them for the cluster's, and ran its instances as
// they were then. 503 sends the caller to the next server.
func (s *Server) read(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.raft.CaughtUp() {
			writeErr(w, http.StatusServiceUnavailable, errStarting)
			return
		}
		h(w, r)
	}
}

// ApplyResult says what happened to one object.
type ApplyResult struct {
	Ref        string `json:"ref"`
	Action     string `json:"action"` // created, changed, unchanged
	Generation uint64 `json:"generation,omitempty"`
	SourceOnly bool   `json:"sourceOnly,omitempty"`
	GitHold    bool   `json:"gitHold,omitempty"`
}

// Match pins both the identity and the last write. Zeroes require absence.
type Match struct {
	UID     uint64 `json:"uid"`
	Version uint64 `json:"version"`
}

// maxApply is the largest body an apply takes.
const maxApply = 8 << 20

func (s *Server) handleApply(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxApply+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if len(body) > maxApply {
		writeErr(w, http.StatusRequestEntityTooLarge, fmt.Errorf("more than %d MiB in one apply", maxApply>>20))
		return
	}
	// A separate path makes old servers reject rather than ignore the conditions.
	var expect map[string]Match
	var gitset string
	var commit string
	var resume bool
	var members map[string]Match
	var repository *Match
	if r.URL.Path == "/v1/apply-checked" {
		var req struct {
			Objects    json.RawMessage  `json:"objects"`
			Expect     map[string]Match `json:"expect"`
			GitSet     string           `json:"gitset"`
			GitCommit  string           `json:"gitCommit"`
			GitResume  bool             `json:"gitResume"`
			Members    map[string]Match `json:"members"`
			Repository *Match           `json:"repository"`
		}
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.DisallowUnknownFields()
		if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF || len(req.Expect) == 0 || len(req.Objects) == 0 || req.Objects[0] != '[' {
			writeErr(w, http.StatusBadRequest, errors.New("need objects and expect"))
			return
		}
		body, expect = req.Objects, req.Expect
		gitset, members = req.GitSet, req.Members
		commit, resume = req.GitCommit, req.GitResume
		repository = req.Repository
		if repository != nil && (repository.UID == 0 || repository.Version == 0 || commit == "") {
			writeErr(w, http.StatusBadRequest, errors.New("need repository uid, version and gitCommit"))
			return
		}
		if commit != "" && (gitset == "" || members != nil || !spec.ValidGitID(commit)) || resume && commit == "" {
			writeErr(w, http.StatusBadRequest, errors.New("need gitset and full gitCommit for sync"))
			return
		}
		if !s.raft.Ready() {
			writeErr(w, http.StatusServiceUnavailable, errStarting)
			return
		}
	}
	var objs []*spec.Object
	if t := bytes.TrimSpace(body); len(t) > 0 && (t[0] == '[' || t[0] == '{') {
		var raw []json.RawMessage
		if t[0] == '{' {
			raw = []json.RawMessage{t}
		} else if err := json.Unmarshal(t, &raw); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		for _, b := range raw {
			o, err := spec.ParseJSON(b)
			if err != nil {
				writeErr(w, http.StatusBadRequest, err)
				return
			}
			objs = append(objs, o)
		}
	} else if objs, err = spec.ParseYAML(body); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if len(objs) == 0 {
		writeErr(w, http.StatusBadRequest, errors.New("no objects"))
		return
	}
	seen := map[string]bool{}
	for _, o := range objs {
		if ns := r.PathValue("namespace"); ns != "" && !slices.Contains(s.cfg.Namespaces[ns].members(o.Kind), o.Name) {
			writeErr(w, 400, fmt.Errorf("%s is not in namespace %s", o.Ref(), ns))
			return
		}
		if seen[o.Ref()] {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("%s is there twice", o.Ref()))
			return
		}
		if gitset != "" && !slices.Contains(spec.GitKinds, o.Kind) {
			writeErr(w, http.StatusBadRequest, errors.New("unsupported Git manifest kind"))
			return
		}
		if expect != nil {
			if _, ok := expect[o.Ref()]; !ok || len(expect) != len(objs) {
				writeErr(w, http.StatusBadRequest, errors.New("need one match per object"))
				return
			}
		}
		seen[o.Ref()] = true
	}
	dry := r.URL.Query().Get("dry") != ""
	var check func() error
	if expect != nil {
		if gitset != "" && spec.ValidName(gitset, 50) != nil || members != nil && (len(objs) != 1 || objs[0].Kind != spec.KindService || len(members) == 0) {
			writeErr(w, http.StatusBadRequest, errors.New("invalid gitset or members"))
			return
		}
		check = func() error {
			if members != nil {
				if err := s.checkScaleRoutes(objs[0].Name); err != nil {
					return err
				}
			}
			if gitset != "" {
				if err := s.checkRepository(gitset, repository, commit, dry); err != nil {
					return err
				}
			}
			return s.checkExpected(objs, expect, gitset)
		}
	}
	// ?generation=N: only over that generation of the one object (0:
	// only when it isn't there), for a read, a change and an apply back
	// that mustn't undo what somebody else applied in between.
	over, onlyOver := uint64(0), false
	if g := r.URL.Query().Get("generation"); g != "" {
		if over, err = strconv.ParseUint(g, 10, 64); err != nil || len(objs) != 1 {
			writeErr(w, http.StatusBadRequest, errors.New("generation: a number, for an apply of one object"))
			return
		}
		onlyOver = true
	}
	var results []ApplyResult
	bad := false // the objects' fault, not the cluster's
	err = s.applyFresh(r.Context(), func() (*store.Batch, error) {
		if check != nil {
			if err := check(); err != nil {
				return nil, err
			}
		}
		var read *store.RolloutRead
		if members != nil {
			var err error
			read, err = s.checkMembers(objs[0].Name, members)
			if err != nil {
				return nil, err
			}
		}
		var ops []store.Op
		results = results[:0]
		for _, o := range objs {
			res := ApplyResult{Ref: o.Ref(), Action: "created"}
			cur := s.store.Get(o.Kind, o.Name)
			if _, named := r.Context().Value(namespaceAdminKey{}).(namespaceAdmin); named && (!stageTarget(o) || cur != nil && (!stageTarget(cur) || !s.visibleMember(r, cur))) {
				return nil, fmt.Errorf("%w: namespace administrators cannot apply managed or incompatible workload %s", store.ErrConflict, o.Ref())
			}
			if cur != nil && !cur.PreviewUntil.IsZero() {
				return nil, fmt.Errorf("%w: %s is a temporary preview", store.ErrConflict, o.Ref())
			}
			if onlyOver {
				var have uint64
				if cur != nil {
					have = cur.Generation
				}
				if have != over {
					return nil, fmt.Errorf("%w: %s is at generation %d, not %d", store.ErrConflict, o.Ref(), have, over)
				}
			}
			if cur != nil {
				res.Action, res.Generation = "changed", cur.Generation
				if s.sameSpec(cur, o) {
					if mapsEqual(cur.Labels, o.Labels) {
						res.Action = "unchanged"
					} else if cur.Kind == spec.KindSecret {
						// Re-sealing a Secret writes fresh ciphertext.
						res.Generation++
					}
				} else {
					res.Generation++
				}
			} else {
				res.Generation = 1
			}
			if gitset != "" && cur != nil {
				res.GitHold = cur.GitHold
				if cur.GitHold && !dry && !resume {
					return nil, fmt.Errorf("%w: Git sync paused after rollback of %s", store.ErrConflict, o.Ref())
				}
				if commit != "" && res.Action == "unchanged" && (cur.GitCommit != commit || cur.GitHold) {
					res.Action, res.SourceOnly = "changed", true
				}
			}
			results = append(results, res)
			if res.Action == "unchanged" {
				continue
			}
			// A copy: planning again starts from what was sent.
			o = o.Clone()
			o.GitCommit = commit
			if cur != nil && commit == "" && cur.Labels["gitset"] == o.Labels["gitset"] {
				// An unrelated live edit isn't permission to restart sync.
				o.GitHold = cur.GitHold
			}
			if res.SourceOnly {
				o.Spec, o.Set = cur.Spec, cur.Set
			}
			if o.Kind == spec.KindSecret {
				if err := s.sealSecret(o); err != nil {
					bad = true
					return nil, err
				}
			}
			var v uint64
			if cur != nil {
				o.Owner, v = cur.Owner, cur.Version
			}
			op := store.Put(o).IfVersion(v)
			op.IfRollout = read
			ops = append(ops, op)
		}
		if err := s.armCanaries(ops); err != nil {
			bad = true
			return nil, err
		}
		if dry {
			_, err := s.quotaCheck(&store.Batch{Ops: ops, Atomic: true}, nil)
			return nil, err
		}
		if len(ops) == 0 && check == nil {
			return nil, nil
		}
		// Even an unchanged checked apply confirms the inventory at a
		// committed log position. No op carries the replica read set here.
		if len(ops) == 0 && members != nil {
			return &store.Batch{BeforeAppend: func() error {
				if err := check(); err != nil {
					return err
				}
				_, err := s.checkMembers(objs[0].Name, members)
				return err
			}}, nil
		}
		return &store.Batch{Ops: ops, Atomic: true, BeforeAppend: check}, nil
	})
	if err != nil {
		code := errCode(err)
		if bad {
			code = http.StatusBadRequest
		}
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), results)
}

// Include unchanged objects in the read set, without rewriting them. The
// leader repeats these checks under the append lock after pending reports.
func (s *Server) checkExpected(objs []*spec.Object, expect map[string]Match, set string) error {
	for _, o := range objs {
		var have Match
		cur := s.store.Get(o.Kind, o.Name)
		if cur != nil {
			have = Match{cur.UID, cur.Version}
		}
		if expect[o.Ref()] != have || set != "" && (o.Labels["gitset"] != set || cur != nil && (cur.Labels["gitset"] != set || cur.Owner != "")) {
			return fmt.Errorf("%w: %s changed since read", store.ErrConflict, o.Ref())
		}
	}
	if set != "" {
		for _, k := range spec.GitKinds {
			list, _ := s.store.List(k, nil)
			for _, o := range list {
				if _, ok := expect[o.Ref()]; !ok && o.Labels["gitset"] == set {
					return fmt.Errorf("%w: Git inventory changed", store.ErrConflict)
				}
			}
		}
	}
	return nil
}

func (s *Server) checkMembers(name string, members map[string]Match) (*store.RolloutRead, error) {
	v, errs := ctrl.Load(s.store)
	v.Now = time.Now().UTC()
	svc := v.Services[name]
	conflict := fmt.Errorf("%w: sampled replicas changed", store.ErrConflict)
	if len(errs) != 0 || svc == nil || len(members) != svc.Spec.ReplicaCount() {
		return nil, conflict
	}
	for id, m := range members {
		in := v.Instances[id]
		if in == nil || in.Owner != svc.Ref() || in.UID != m.UID || in.Version != m.Version || in.Spec.Desired != spec.DesiredRun || in.Status.Phase != spec.PhaseRunning {
			return nil, conflict
		}
	}
	status, read := v.ObserveRollout(svc)
	copy := *svc
	copy.Status = status
	if !spec.RolloutReady(&copy) {
		return nil, conflict
	}
	return read, nil
}

// sameSpec compares an applied object with what's stored; Secrets are
// compared open.
func (s *Server) sameSpec(cur, o *spec.Object) bool {
	a := cur.Spec
	if cur.Kind == spec.KindSecret {
		open, err := s.openSecret(cur, true)
		if err != nil {
			return false
		}
		a = open.Spec
	}
	var x, y any
	json.Unmarshal(a, &x)
	json.Unmarshal(o.Spec, &y)
	xb, _ := json.Marshal(x)
	yb, _ := json.Marshal(y)
	return bytes.Equal(xb, yb)
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

func kindOf(w http.ResponseWriter, r *http.Request) (string, bool) {
	kind, ok := spec.KnownKind(r.PathValue("kind"))
	if !ok {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no kind %q", r.PathValue("kind")))
	}
	return kind, ok
}

// wait blocks a read with ?index= until the kinds change past it, for
// up to ?wait= (5m at most).
func (s *Server) wait(r *http.Request, kinds ...string) {
	index, _ := strconv.ParseUint(r.URL.Query().Get("index"), 10, 64)
	if index == 0 {
		return
	}
	d, err := time.ParseDuration(r.URL.Query().Get("wait"))
	if err != nil || d <= 0 {
		d = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(r.Context(), min(d, 5*time.Minute))
	defer cancel()
	s.store.Wait(ctx, index, kinds...)
}

func (s *Server) visibleMember(r *http.Request, o *spec.Object) bool {
	return s.cfg.Namespaces[r.PathValue("namespace")].Isolation == nil || s.tenants.workload(o)
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindOf(w, r)
	if !ok {
		return
	}
	sel, err := spec.ParseSelector(r.URL.Query().Get("selector"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	s.wait(r, kind)
	var members map[string]bool
	if ns := r.PathValue("namespace"); ns != "" {
		members = make(map[string]bool)
		for _, id := range s.cfg.Namespaces[ns].members(kind) {
			members[id] = true
		}
	}
	if members == nil && kind != spec.KindSecret && len(sel) == 0 && !(kind == spec.KindConfig && len(s.tenants.sources) > 0) {
		// All of a kind, as a watch sends them: the JSON kept for the
		// agents is the JSON of this list.
		part, index := s.watchPart(kind)
		w.Header().Set("Content-Type", "application/json")
		if index > 0 {
			w.Header().Set("X-Nothing-Index", strconv.FormatUint(index, 10))
		}
		io.WriteString(w, "[")
		w.Write(part)
		io.WriteString(w, "]\n")
		return
	}
	// The index is the one the list was read at: a later one would let a
	// blocking query from it sleep through a write that landed in between.
	objs, index := s.store.List(kind, func(o *spec.Object) bool {
		return (members == nil || members[o.Name]) && sel.Matches(o.Labels)
	})
	out := make([]*spec.Object, 0, len(objs))
	for _, o := range objs {
		if members != nil && !s.visibleMember(r, o) {
			continue
		}
		if kind == spec.KindSecret {
			if o, err = s.openSecret(o, false); err != nil {
				writeErr(w, http.StatusInternalServerError, err)
				return
			}
		} else if len(o.History) > 0 {
			// The stored one stays as it is: a copy of its fields, which
			// is all that leaving the history out takes.
			c := *o
			c.History = nil
			o = &c
		}
		out = append(out, o)
	}
	writeJSON(w, index, out)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindOf(w, r)
	if !ok {
		return
	}
	s.wait(r, kind)
	index := s.store.KindIndex(kind) // before the read, so never newer than it
	o := s.store.Get(kind, r.PathValue("name"))
	if o == nil || !s.visibleMember(r, o) {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no %s %q", kind, r.PathValue("name")))
		return
	}
	if kind == spec.KindSecret {
		var err error
		if o, err = s.openSecret(o, r.URL.Query().Get("reveal") != ""); err != nil {
			writeErr(w, http.StatusInternalServerError, err)
			return
		}
	}
	if s.cfg.Namespaces[r.PathValue("namespace")].Isolation != nil {
		o = o.Clone()
		o.History = nil
	}
	writeJSON(w, index, o)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindOf(w, r)
	if !ok {
		return
	}
	res, err := s.apply(r.Context(), &store.Batch{Ops: []store.Op{store.Delete(kind, r.PathValue("name"))}})
	if err == nil {
		err = res.Err()
	}
	if err != nil {
		code := errCode(err)
		if errors.Is(err, store.ErrNotFound) {
			code = http.StatusNotFound
		}
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), map[string]string{"deleted": kind + "/" + r.PathValue("name")})
}

func holdGit(o *spec.Object) {
	o.GitCommit = ""
	o.GitHold = o.Labels["gitset"] != "" && slices.Contains(spec.GitKinds, o.Kind)
}

func (s *Server) handleRollback(w http.ResponseWriter, r *http.Request) {
	kind, ok := kindOf(w, r)
	if !ok {
		return
	}
	target := r.PathValue("generation")
	reviewed := target != ""
	if reviewed {
		if r.URL.RawQuery != "" || kind == spec.KindSecret || !slices.Contains(spec.Applied, kind) {
			writeErr(w, http.StatusBadRequest, errors.New("expected a non-Secret applied object and no query"))
			return
		}
	} else {
		target = r.URL.Query().Get("generation")
	}
	var requested uint64
	if reviewed || r.URL.Query().Has("generation") {
		n, err := strconv.ParseUint(target, 10, 64)
		if err != nil || (reviewed && n == 0) {
			writeErr(w, http.StatusBadRequest, errors.New("invalid rollback generation"))
			return
		}
		requested = n
	}
	var sourceUID, sourceGeneration uint64
	var out ApplyResult
	missing := false
	err := s.applyFresh(r.Context(), func() (*store.Batch, error) {
		cur := s.store.Get(kind, r.PathValue("name"))
		if cur == nil {
			missing = true
			return nil, fmt.Errorf("no %s %q", kind, r.PathValue("name"))
		}
		if reviewed && (cur.Owner != "" || !cur.PreviewUntil.IsZero() ||
			r.PathValue("uid") != strconv.FormatUint(cur.UID, 10) || r.PathValue("version") != strconv.FormatUint(cur.Version, 10)) {
			return nil, fmt.Errorf("%w: reopen revisions and review this object again", store.ErrConflict)
		}
		// A concurrent rollback must not make this request undo it on retry.
		if sourceGeneration == 0 {
			sourceUID, sourceGeneration = cur.UID, cur.Generation
		} else if cur.UID != sourceUID || cur.Generation != sourceGeneration {
			return nil, fmt.Errorf("%w: rollback source changed", store.ErrConflict)
		}
		want := requested
		var read *store.RolloutRead
		if over := r.PathValue("over"); over != "" {
			if kind != spec.KindService || r.PathValue("uid") != strconv.FormatUint(cur.UID, 10) || over != strconv.FormatUint(cur.Generation, 10) || want != 0 || cur.Generation < 2 {
				return nil, fmt.Errorf("%w: rollout changed", store.ErrConflict)
			}
			svc, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](cur)
			if err != nil || svc.Spec.Every || svc.Status.Generation != cur.Generation || svc.Spec.ReplicaCount() < 1 || spec.RolloutReady(svc) {
				return nil, fmt.Errorf("%w: no failing rollout", store.ErrConflict)
			}
			v, errs := ctrl.Load(s.store)
			v.Now = time.Now().UTC()
			svc.Status, read = v.ObserveRollout(svc)
			if len(errs) != 0 || spec.RolloutReady(svc) || (svc.Status.Ready >= svc.Spec.ReplicaCount() && svc.Status.Updated == svc.Status.Replicas) {
				return nil, fmt.Errorf("%w: cannot confirm failure", store.ErrConflict)
			}
			want = cur.Generation - 1
		}
		var rev *spec.Revision
		for i := range cur.History { // newest first
			h := &cur.History[i]
			if (want == 0 && h.Generation < cur.Generation) || h.Generation == want {
				rev = h
				break
			}
		}
		if rev == nil {
			missing = true
			return nil, fmt.Errorf("%s has no generation %d to go back to", cur.Ref(), want)
		}
		o := cur.Clone()
		o.Spec, o.Status, o.History = rev.Spec, nil, nil
		if reviewed && s.sameSpec(cur, o) {
			return nil, fmt.Errorf("%w: selected spec already current", store.ErrConflict)
		}
		holdGit(o)
		if kind == spec.KindRoute {
			o.Status = json.RawMessage(`{}`) // restoring a plan never authorizes traffic
		}
		out = ApplyResult{Ref: o.Ref(), Action: "changed", Generation: cur.Generation + 1}
		op := store.Put(o).IfVersion(cur.Version)
		op.UID, op.IfRollout = cur.UID, read
		b := &store.Batch{Ops: []store.Op{op}, ManualRollback: r.PathValue("over") == ""}
		if g, ok := r.Context().Value(promotionKey{}).(promotionGrant); ok {
			g.bind(b)
		}
		return b, nil
	})
	if err != nil {
		code := errCode(err)
		if missing {
			code = http.StatusNotFound
		}
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), out)
}

func (s *Server) handleNodeSpec(w http.ResponseWriter, r *http.Request) {
	var ns spec.NodeSpec
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&ns); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	missing := false
	err := s.applyFresh(r.Context(), func() (*store.Batch, error) {
		o := s.store.Get(spec.KindNode, r.PathValue("name"))
		if o == nil {
			missing = true
			return nil, fmt.Errorf("no node %q", r.PathValue("name"))
		}
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if err != nil {
			return nil, err
		}
		n.Spec = ns
		return &store.Batch{Ops: []store.Op{store.Put(n.Object()).IfVersion(o.Version)}}, nil
	})
	if err != nil {
		code := errCode(err)
		if missing {
			code = http.StatusNotFound
		}
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), ns)
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var hb node.Heartbeat
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&hb); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	name := r.PathValue("name")
	hb.Status.WorkspaceRun = ""
	var grant Worker
	hb.Status.Enrolled = false
	if worker, ok := s.placement(name); ok {
		grant, ok = s.workerScope(w, r)
		if !ok {
			return
		}
		if grant.workspaceRun != "" && !s.workspaceActive(name, grant.workspaceRun) {
			writeErr(w, http.StatusForbidden, errors.New("workspace run not active here"))
			return
		}
		hb.Labels = worker.Labels
		hb.Status = spec.NodeStatus{
			Enrolled: s.cfg.WorkerNetwork.Reserved(name),
			Address:  worker.Address, IP: worker.IP, OS: worker.OS, Arch: worker.Arch,
			Runtimes: worker.Runtimes, Volumes: worker.Volumes, CPU: worker.CPU, Memory: worker.Memory,
			Disk: worker.Disk, IOPS: worker.IOPS, WorkspaceRun: grant.workspaceRun,
			Limits: hb.Status.Limits, Version: hb.Status.Version,
			SupervisorVersion: hb.Status.SupervisorVersion, InstalledVersion: hb.Status.InstalledVersion,
			IdleUpgrade: hb.Status.IdleUpgrade,
			FleetOnly:   hb.Status.FleetOnly,
		}
	} else if limit, ok := s.cfg.CapacityCeilings[name]; ok {
		limit.bound(&hb.Status)
	}
	s.mu.Lock()
	ended, gone := s.gone[name]
	s.mu.Unlock()
	if gone && time.Since(ended) < goneFor {
		writeErr(w, http.StatusGone, fmt.Errorf("node %s's machine was ended by its pool", name))
		return
	}
	if err := s.heartbeat(r.Context(), name, &hb, grant); err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	if r.URL.Query().Get("idle") == "1" {
		s.confirmIdle(w, r, name)
		return
	}
	writeJSON(w, s.store.Index(), map[string]bool{"ok": true})
}

// An unchanged heartbeat need not have written anything. Commit a barrier
// before confirming idleness so a partitioned leader can't authorize exit.
func (s *Server) confirmIdle(w http.ResponseWriter, r *http.Request, name string) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	term := s.raft.ReadyTerm()
	if term == 0 {
		writeErr(w, http.StatusServiceUnavailable, errStarting)
		return
	}
	fleet := r.URL.Query().Has("fleet")
	if _, err := s.raft.Apply(ctx, nil); err != nil {
		writeErr(w, http.StatusServiceUnavailable, err)
		return
	}
	index := s.store.Index()
	v, errs := ctrl.Load(s.store)
	v.Now = time.Now().UTC()
	version := ""
	idle := v.SupervisorIdle(name)
	if fleet {
		s.controllerClock(v)
		s.workerGrants(v)
		v.HealthyVoters = s.raft.HealthyVoters(min(s.cfg.HeartbeatTTL, 5*time.Second))
		version = r.URL.Query().Get("fleet")
		idle = v.LeaderTerm == term && v.FleetExit(name, version)
	}
	idle = idle && len(errs) == 0 && index == s.store.Index() && term == s.raft.ReadyTerm() && ctx.Err() == nil
	writeJSON(w, index, map[string]any{"ok": true, "idle": idle, "index": index, "fleet": version})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	var ups []node.StatusUpdate
	if err := json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&ups); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	nodeName := r.PathValue("name")
	_, enrolled := s.placement(nodeName)
	var grant Worker
	if enrolled {
		var ok bool
		if grant, ok = s.workerScope(w, r); !ok {
			return
		}
	}
	check := s.workerGuard(nodeName, grant)
	if grant.workspaceRun != "" && !s.workspaceActive(nodeName, grant.workspaceRun) {
		writeErr(w, http.StatusForbidden, errors.New("workspace run not active here"))
		return
	}
	var ops []store.Op
	for _, u := range ups {
		o := s.store.Get(spec.KindInstance, u.Name)
		if o == nil || o.UID != u.UID {
			continue // deleted, or made again: this status is old
		}
		var at struct {
			Node string `json:"node"`
		}
		if json.Unmarshal(o.Spec, &at) != nil || at.Node != nodeName {
			continue
		}
		if pin := grant.workspaceRun; pin != "" {
			in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
			if err != nil || in.Spec.Template.WorkspaceKey() != pin || in.Status.Terminal() {
				continue
			}
		}
		b, _ := json.Marshal(u.Status)
		if bytes.Equal(b, o.Status) {
			// What the servers have: a write of it would be a new
			// version of nothing, and a watch for every agent.
			continue
		}
		op := store.Status(spec.KindInstance, u.Name, b)
		op.UID = u.UID
		if enrolled {
			var prev spec.InstanceStatus
			if len(o.Status) != 0 && (json.Unmarshal(o.Status, &prev) != nil || finished(&prev)) {
				continue
			}
			op = op.IfVersion(o.Version)
		}
		ops = append(ops, op)
	}
	if len(ops) > 0 {
		res, err := s.apply(r.Context(), &store.Batch{Ops: ops, BeforeAppend: check})
		if err == nil && enrolled && res.Err() != nil {
			// The assignment or status changed concurrently. Have the agent
			// retry; a stale or finished instance will then be skipped above.
			writeErr(w, http.StatusServiceUnavailable, res.Err())
			return
		}
		if err != nil {
			writeErr(w, errCode(err), err)
			return
		}
	}
	writeJSON(w, s.store.Index(), map[string]int{"written": len(ops)})
}

func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
	var kinds []string
	for _, k := range strings.Split(r.URL.Query().Get("kinds"), ",") {
		kind, ok := spec.KnownKind(k)
		if !ok {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("no kind %q", k))
			return
		}
		kinds = append(kinds, kind)
	}
	s.wait(r, kinds...)
	out := node.Watch{Index: s.store.KindIndex(kinds...)}
	// Nothing new for a watcher that can take that for an answer: its
	// index back, and none of the objects it already has.
	asked, _ := strconv.ParseUint(r.URL.Query().Get("index"), 10, 64)
	if asked != 0 && asked == out.Index && r.URL.Query().Get("unchanged") != "" {
		out.Unchanged = true
		writeJSON(w, out.Index, out)
		return
	}
	if asked != 0 && asked < out.Index && r.URL.Query().Get("delta") != "" {
		s.watchDelta(w, kinds, asked, out.Index)
		return
	}
	// Every agent asks for the same objects after every change: each
	// kind's are put into JSON once and kept until one of them changes.
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Nothing-Index", strconv.FormatUint(out.Index, 10))
	fmt.Fprintf(w, `{"index":%d,"objects":[`, out.Index)
	sep := ""
	for _, kind := range kinds {
		if part, _ := s.watchPart(kind); len(part) > 0 {
			io.WriteString(w, sep)
			w.Write(part)
			sep = ","
		}
	}
	io.WriteString(w, "]}\n")
}

// watchDelta answers a watcher that has the objects as they were at
// asked, and asked with delta=1: the objects written since, and every
// object there is by ref, UID and version, in a full answer's order. The
// watcher puts its own in that order, drops the ones not named, and asks
// for everything again if one it's left with isn't at the version named.
// An object's version is the index of its last write, so the ones past
// asked are the ones that changed; the list was read after the index, so
// it may hold a later write too, which the next answer sends again.
func (s *Server) watchDelta(w http.ResponseWriter, kinds []string, asked, index uint64) {
	var objs, live bytes.Buffer
	for _, kind := range kinds {
		list, _ := s.store.List(kind, nil)
		for _, o := range list {
			if s.tenants.sources[o.Ref()] != "" {
				continue
			}
			if o.Version > asked {
				c := o
				if kind == spec.KindSecret {
					open, err := s.openSecret(o, true)
					if err != nil {
						// Left out of both: the watcher drops it, as
						// it never got it in a full answer either.
						s.cfg.Logf("watch: %v", err)
						continue
					}
					c = open
				} else if len(o.History) > 0 {
					d := *o
					d.History = nil
					c = &d
				}
				b, err := json.Marshal(c)
				if err != nil {
					s.cfg.Logf("watch: %s: %v", o.Ref(), err)
					continue
				}
				if objs.Len() > 0 {
					objs.WriteByte(',')
				}
				objs.Write(b)
			}
			if live.Len() > 0 {
				live.WriteByte(',')
			}
			live.WriteString(`{"ref":`)
			live.Write(jsonQuote(o.Kind + "/" + o.Name))
			live.WriteString(`,"uid":`)
			live.Write(strconv.AppendUint(live.AvailableBuffer(), o.UID, 10))
			live.WriteString(`,"version":`)
			live.Write(strconv.AppendUint(live.AvailableBuffer(), o.Version, 10))
			live.WriteByte('}')
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Nothing-Index", strconv.FormatUint(index, 10))
	fmt.Fprintf(w, `{"index":%d,"delta":true,"objects":[`, index)
	w.Write(objs.Bytes())
	io.WriteString(w, `],"live":[`)
	w.Write(live.Bytes())
	io.WriteString(w, "]}\n")
}

// jsonQuote is s as a JSON string: as it is between quotes when it's
// plain, which every name is.
func jsonQuote(s string) []byte {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c >= 0x7f || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			b, _ := json.Marshal(s)
			return b
		}
	}
	b := make([]byte, 0, len(s)+2)
	b = append(b, '"')
	b = append(b, s...)
	return append(b, '"')
}

// watched is one kind's objects as a watch sends them.
type watched struct {
	objs []*spec.Object
	json []byte                  // the objects without their history, with commas between
	each map[*spec.Object][]byte // every one's own, for the next time one of them changes
}

// watchPart is kind's objects as JSON for a watch, with commas between
// them, and the index they were read at. Secrets are opened each time and
// not kept.
func (s *Server) watchPart(kind string) ([]byte, uint64) {
	objs, index := s.store.List(kind, nil)
	var had *watched
	if kind != spec.KindSecret {
		s.mu.Lock()
		had = s.watched[kind]
		s.mu.Unlock()
		// The store replaces what it changes: the same objects are the
		// same JSON.
		if had != nil && slices.Equal(had.objs, objs) {
			return had.json, index
		}
	}
	var buf bytes.Buffer
	var each map[*spec.Object][]byte
	if kind != spec.KindSecret {
		each = make(map[*spec.Object][]byte, len(objs))
	}
	if had != nil {
		buf.Grow(len(had.json) + 512)
	}
	for _, o := range objs {
		if s.tenants.sources[o.Ref()] != "" {
			continue
		}
		stored := o
		if had != nil {
			if b, ok := had.each[o]; ok {
				if buf.Len() > 0 {
					buf.WriteByte(',')
				}
				buf.Write(b)
				each[o] = b
				continue
			}
		}
		if kind == spec.KindSecret {
			open, err := s.openSecret(o, true)
			if err != nil {
				s.cfg.Logf("watch: %v", err)
				continue
			}
			o = open
		} else if len(o.History) > 0 {
			c := *o
			c.History = nil
			o = &c
		}
		b, err := json.Marshal(o)
		if err != nil {
			s.cfg.Logf("watch: %s: %v", o.Ref(), err)
			continue
		}
		if buf.Len() > 0 {
			buf.WriteByte(',')
		}
		buf.Write(b)
		if each != nil {
			each[stored] = b
		}
	}
	if kind != spec.KindSecret {
		s.mu.Lock()
		if s.watched == nil {
			s.watched = map[string]*watched{}
		}
		s.watched[kind] = &watched{objs: objs, json: buf.Bytes(), each: each}
		s.mu.Unlock()
	}
	return buf.Bytes(), index
}

func (s *Server) handleRunSchedule(w http.ResponseWriter, r *http.Request) {
	o := s.store.Get(spec.KindSchedule, r.PathValue("name"))
	if o == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no schedule %q", r.PathValue("name")))
		return
	}
	sc, err := spec.Decode[spec.ScheduleSpec, spec.ScheduleStatus](o)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if sc.Spec.Workflow != "" {
		out, code, err := s.startRun(r.Context(), sc.Spec.Workflow, ctrl.StartRequest{Inputs: sc.Spec.Inputs, By: sc.Ref(), Labels: map[string]string{"schedule": sc.Name}}, nil)
		if err != nil {
			writeErr(w, code, err)
			return
		}
		writeJSON(w, s.store.Index(), map[string]string{"run": out.Run})
		return
	}
	j := ctrl.ScheduledJob(sc, time.Now().UTC())
	j.Status = spec.JobStatus{Phase: spec.JobPending}
	res, err := s.apply(r.Context(), &store.Batch{Ops: []store.Op{store.Put(j.Object()).IfVersion(0)}})
	if err == nil {
		err = res.Err()
	}
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	writeJSON(w, s.store.Index(), map[string]string{"job": j.Name})
}

// handleLogs fetches an instance's logs from the agent on its node.
// handleNodeGC asks the node's agent for a gc pass and passes its answer on.
func (s *Server) handleNodeGC(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	no := s.store.Get(spec.KindNode, name)
	if no == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no node %q", name))
		return
	}
	n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](no)
	if err != nil || n.Status.Address == "" {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("node %s has no agent address", name))
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, s.cfg.Scheme+"://"+n.Status.Address+"/v1/agent/gc?"+r.URL.RawQuery, nil)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	resp, err := s.callback(req, name)
	if err != nil {
		writeErr(w, http.StatusBadGateway, fmt.Errorf("node %s: %v", name, err))
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, io.LimitReader(resp.Body, 4<<20))
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	o := s.store.Get(spec.KindInstance, r.PathValue("name"))
	if o == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("no instance %q", r.PathValue("name")))
		return
	}
	in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	no := s.store.Get(spec.KindNode, in.Spec.Node)
	if no == nil {
		writeErr(w, http.StatusNotFound, fmt.Errorf("node %s is gone", in.Spec.Node))
		return
	}
	n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](no)
	if err != nil || n.Status.Address == "" {
		writeErr(w, http.StatusServiceUnavailable, fmt.Errorf("node %s has no agent address", in.Spec.Node))
		return
	}
	u := s.cfg.Scheme + "://" + n.Status.Address + "/v1/agent/instances/" + url.PathEscape(in.Name) + "/logs?" + r.URL.RawQuery
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, u, nil)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	resp, err := s.callback(req, in.Spec.Node)
	if err != nil {
		writeErr(w, http.StatusBadGateway, fmt.Errorf("node %s: %v", in.Spec.Node, err))
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 32<<10)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if err != nil {
			return
		}
	}
}
