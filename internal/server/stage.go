package server

import (
	"cmp"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const StagePath = "/v1/stage"

// StageRequest deliberately accepts no commands, paths or objects from a build.
type StageRequest struct {
	Action           string         `json:"action"`
	Run              string         `json:"run"`
	Workflow         string         `json:"workflow,omitempty"`
	Jobs             []string       `json:"jobs,omitempty"`
	Migration        string         `json:"migration,omitempty"`
	Commit           string         `json:"commit"`
	Route            string         `json:"route"`
	Host             string         `json:"host"`
	Ingress          []string       `json:"ingress,omitempty"`
	ProgressDeadline *spec.Duration `json:"progressDeadline,omitempty"`
	Signature        string         `json:"signature,omitempty"`
	Approval         string         `json:"approval,omitempty"`
}

const stageObservation = spec.Duration(2 * time.Minute)

// Resolve defaults without adding them to legacy plans or signatures.
func (p StageRequest) buildSelection() (string, []string, bool) {
	workflow := cmp.Or(p.Workflow, "build")
	jobs := p.Jobs
	if jobs == nil {
		jobs = []string{"checkout", "test", "build", "package", "archive"}
	}
	if spec.ValidName(workflow, spec.MaxWorkflowName) != nil || len(jobs) != 5 {
		return "", nil, false
	}
	if p.Migration != "" {
		jobs = slices.Concat(jobs, []string{p.Migration})
	}
	for i, name := range jobs {
		if spec.ValidName(name, spec.MaxWorkflowJobName) != nil || slices.Contains(jobs[:i], name) {
			return "", nil, false
		}
	}
	return workflow, jobs, true
}

func (p StageRequest) Valid() bool {
	if _, _, ok := p.buildSelection(); !ok {
		return false
	}
	if d := p.ProgressDeadline; d != nil && (p.Action != "attach" || *d <= 2*stageObservation) {
		return false
	}
	if p.Signature != "" && stageSignature(p.Signature) == nil {
		return false
	}
	if spec.ValidName(p.Run, 63) != nil || !spec.ValidGitID(p.Commit) || strings.Trim(p.Commit, "0") == "" ||
		spec.ValidName(p.Route, 24) != nil || !previewDomain(p.Host) || p.Approval != "" && ApprovalExpiry(p.Approval) == 0 {
		return false
	}
	if p.Action == "prepare" {
		return len(p.Ingress) == 0
	}
	if p.Action != "attach" || len(p.Ingress) < 1 || len(p.Ingress) > 16 {
		return false
	}
	for i, n := range p.Ingress {
		if spec.ValidName(n, 63) != nil || slices.Contains(p.Ingress[:i], n) {
			return false
		}
	}
	return true
}

type StagePlan struct {
	StageRequest
	RunUID             uint64               `json:"runUID"`
	WorkflowGeneration uint64               `json:"workflowGeneration"`
	SHA256             string               `json:"sha256"`
	Candidate          string               `json:"candidate"`
	CandidateUID       uint64               `json:"candidateUID,omitempty"`
	Primary            string               `json:"primary"`
	PrimaryRevision    spec.ServiceRevision `json:"primaryRevision"`
	Current            api.CanaryRevision   `json:"current"`
	ServiceSpec        json.RawMessage      `json:"serviceSpec"`
	CanarySteps        []spec.CanaryStep    `json:"canarySteps,omitempty"`
	CanaryMetrics      *spec.CanaryMetrics  `json:"canaryMetrics,omitempty"`
	Check              string               `json:"check,omitempty"`
	Deployment         string               `json:"deployment,omitempty"`
	Applied            bool                 `json:"applied"`
}

func validStageDigest(digest string) bool {
	return hex256(digest) && strings.Trim(digest, "0") != ""
}

// The CLI regenerates the expected Service and policy before showing the plan.
func (p StagePlan) CandidateService() (*spec.Object, error) {
	if !p.Valid() || p.RunUID == 0 || !validStageDigest(p.SHA256) ||
		p.Candidate != fmt.Sprintf("ci-%s-%d", p.Route, p.RunUID) {
		return nil, errors.New("invalid build candidate")
	}
	svc := spec.Service{Meta: spec.Meta{Kind: spec.KindService, Name: p.Candidate}, Spec: spec.ServiceSpec{Template: spec.Template{
		Run: spec.Run{
			User: "release", Exec: "/bin/sh -ec",
			Args:  []string{`test "$(id -u)" -gt 0 && zgap deploy app.zgap --set "DIR=$NOTHING_DIR/bin" && exec "$NOTHING_DIR/bin/app"`},
			Fetch: []spec.Fetch{{URL: "https://" + p.Host + "/" + p.SHA256 + ".zgap", SHA256: p.SHA256, As: "app.zgap"}},
		},
		Ports: []spec.Port{{Name: "http"}}, Ready: &spec.Probe{HTTP: "/verify", Port: "http", Every: spec.Duration(5 * time.Second), Failures: 1},
		Placement: spec.Placement{Nodes: spec.Selector{"release": p.Route}},
		Partition: &spec.PartitionPolicy{StopAfter: spec.Duration(time.Minute)},
	}, Rollout: &spec.Rollout{MinReady: spec.Duration(30 * time.Second)}}}
	o := svc.Object()
	o.Status = nil
	return o, spec.Check(o)
}

func (p StagePlan) Traffic() ([]spec.CanaryStep, *spec.CanaryMetrics) {
	if p.Action != "attach" {
		return nil, nil
	}
	steps := []spec.CanaryStep{
		{Weight: 5, Observe: stageObservation},
		{Weight: 100, Manual: true, Observe: stageObservation},
	}
	metrics := &spec.CanaryMetrics{Ingress: p.Ingress, MinRequests: 100, MaxErrorPercent: 1, MaxP99: spec.Duration(500 * time.Millisecond)}
	if p.ProgressDeadline != nil {
		metrics.ProgressDeadline = *p.ProgressDeadline
	}
	return steps, metrics
}

func (s *Server) handleStage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	_, delegated := r.Context().Value(promotionKey{}).(promotionGrant)
	if r.TLS == nil || s.cfg.Scheme != "https" || !clusterKey(s.cfg.Token) ||
		!delegated && !s.adminBearer(r) || r.URL.Path != StagePath && s.cfg.StageSigner == nil {
		writeErr(w, 403, errors.New("staging requires authenticated HTTPS"))
		return
	}
	s.onLeader(s.quorumRead(s.stage))(w, r)
}

func (s *Server) stage(w http.ResponseWriter, r *http.Request, term uint64, _ bool) {
	var p StageRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if r.URL.RawQuery != "" || r.URL.ForceQuery || dec.Decode(&p) != nil || dec.Decode(new(any)) != io.EOF || !p.Valid() {
		writeErr(w, 400, errors.New("invalid stage request"))
		return
	}
	if r.URL.Path != StagePath && r.URL.Path != deploymentPath(p.Deployment()) {
		writeErr(w, 403, errors.New("request differs from reviewed deployment"))
		return
	}
	plan, b, err := s.stageBatch(p, term)
	if err != nil {
		writeErr(w, 409, err)
		return
	}
	if p.Approval != "" {
		if grant, ok := r.Context().Value(promotionKey{}).(promotionGrant); ok {
			grant.bind(b)
		}
		res, err := s.apply(r.Context(), b)
		if err == nil {
			err = res.Err()
		}
		if err != nil {
			writeErr(w, errCode(err), err)
			return
		}
		o := res.Objects[0]
		if p.Action == "prepare" {
			plan.CandidateUID = o.UID
		} else {
			plan.Check = fmt.Sprintf("%s/%d/%d", o.Name, o.UID, o.Generation)
		}
		plan.Applied = true
	}
	writeJSON(w, 0, plan)
}

func buildCandidate(p StageRequest, o *spec.Object) (StagePlan, error) {
	bad := errors.New("need a successful build Run for this commit with an archived package")
	workflow, jobs, ok := p.buildSelection()
	if o == nil || !ok {
		return StagePlan{}, bad
	}
	r, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
	if err != nil || o.Kind != spec.KindRun || o.Name != p.Run || r.Owner != "Workflow/"+workflow || r.Spec.Workflow != workflow ||
		r.Spec.Number < 1 || r.Name != spec.RunName(workflow, r.Spec.Number) || r.Spec.Generation == 0 || !r.Spec.Workspace ||
		r.Spec.Inputs["ref"] != p.Commit || r.Spec.Cancel || r.Status.Phase != spec.RunSucceeded || r.Status.Finished.IsZero() {
		return StagePlan{}, bad
	}
	for _, name := range jobs {
		j, ok := r.Spec.Jobs[name]
		st := r.Status.Jobs[name]
		if !ok || j.Wait != "" || st == nil || st.Phase != spec.JobSucceeded {
			return StagePlan{}, bad
		}
	}
	digest := r.Status.Jobs[jobs[3]].Outputs["sha256"]
	if !validStageDigest(digest) {
		return StagePlan{}, bad
	}
	plan := StagePlan{
		StageRequest: p, RunUID: r.UID, WorkflowGeneration: r.Spec.Generation,
		SHA256: digest, Candidate: fmt.Sprintf("ci-%s-%d", p.Route, r.UID),
	}
	plan.Approval = ""
	return plan, nil
}

// A newly created Service gets its UID at commit. Give it a separate review
// before attaching traffic, rather than guessing a future log index.
func (s *Server) stageBatch(p StageRequest, term uint64) (StagePlan, *store.Batch, error) {
	run := s.store.Get(spec.KindRun, p.Run)
	plan, err := buildCandidate(p, run)
	if err != nil {
		return plan, nil, err
	}
	svc, err := plan.CandidateService()
	if err != nil {
		return plan, nil, err
	}
	if err := s.cfg.StageSigner.verify(plan); err != nil {
		return plan, nil, err
	}
	plan.ServiceSpec = svc.Spec
	plan.CanarySteps, plan.CanaryMetrics = plan.Traffic()
	routes, index := s.store.List(spec.KindRoute, nil)
	var target *spec.Object
	for _, o := range routes {
		var rt spec.RouteSpec
		if json.Unmarshal(o.Spec, &rt) != nil || rt.Service == svc.Name || rt.CanaryService == svc.Name {
			return plan, nil, errors.New("candidate already referenced")
		}
		if o.Name == p.Route {
			target = o
		}
	}
	if !stageTarget(target) {
		return plan, nil, errors.New("need an unmanaged Route")
	}
	rt, err := spec.Decode[spec.RouteSpec, spec.RouteStatus](target)
	if err != nil || !s.sameSpec(target, rt.Object()) || rt.Spec.CanaryService != "" || rt.Spec.Port != "http" || rt.Spec.GRPC || rt.Spec.BackendTLS != "" ||
		rt.Spec.Limits == nil || rt.Spec.Limits.BackendTimeout.D() < 500*time.Millisecond || rt.Spec.Limits.BackendTimeout.D() > 2*time.Minute {
		return plan, nil, errors.New("need a primary-only HTTP Route on port http with backendTimeout between 500ms and 2m")
	}
	plan.Current = api.CanaryRevision{Name: rt.Name, UID: rt.UID, Generation: rt.Generation}
	plan.Primary = rt.Spec.Service
	primary := s.store.Get(spec.KindService, plan.Primary)
	if primary == nil || !primary.PreviewUntil.IsZero() {
		return plan, nil, errors.New("need a permanent primary Service")
	}
	plan.PrimaryRevision = spec.ServiceRevision{UID: primary.UID, Generation: primary.Generation}
	serviceIndex := s.store.KindIndex(spec.KindService)
	candidate := s.store.Get(spec.KindService, svc.Name)
	op := store.Put(svc).IfVersion(0)
	if p.Action == "prepare" {
		if candidate != nil {
			return plan, nil, errors.New("candidate already exists")
		}
		op.IfRollout = &store.RolloutRead{}
	} else {
		if !stageTarget(candidate) || candidate.Generation != 1 || !s.sameSpec(candidate, svc) {
			return plan, nil, errors.New("need the original prepared candidate")
		}
		plan.CandidateUID = candidate.UID
		rt.Spec.CanaryService = svc.Name
		rt.Spec.CanarySteps, rt.Spec.CanaryMetrics = plan.CanarySteps, plan.CanaryMetrics
		next := rt.Object()
		next.History = nil // The store retains history. Don't send it through Raft.
		if err := spec.Check(next); err != nil {
			return plan, nil, err
		}
		op = store.Put(next).IfVersion(rt.Version)
		if err := s.armCanaries([]store.Op{op}); err != nil {
			return plan, nil, err
		}
	}
	expiry := time.Now().Add(5 * time.Minute).Unix()
	if p.Approval != "" {
		expiry = ApprovalExpiry(p.Approval)
	}
	mac := hmac.New(sha256.New, s.approvalKey[:])
	fmt.Fprintf(mac, "nothing stage v1 %d %d %d %d\n", term, expiry, run.Version, target.Version)
	// Deleting the candidate must not revive a delegated prepare grant.
	signedPrepare := p.Action == "prepare" && p.Signature != ""
	if signedPrepare {
		fmt.Fprintln(mac, serviceIndex)
	}
	enc := json.NewEncoder(mac)
	enc.Encode(plan)
	enc.Encode(target.Spec)
	plan.Approval = fmt.Sprintf("%d.%x", expiry, mac.Sum(nil))
	plan.Deployment = plan.StageRequest.Deployment()
	if p.Approval != "" && !hmac.Equal([]byte(plan.Approval), []byte(p.Approval)) {
		return plan, nil, store.ErrConflict
	}
	check := func() error {
		if signedPrepare && s.store.KindIndex(spec.KindService) != serviceIndex {
			return store.ErrConflict
		}
		if term != s.raft.ReadyTerm() || time.Now().Unix() >= expiry || s.store.KindIndex(spec.KindRoute) != index ||
			s.store.Get(spec.KindRun, p.Run) != run || s.store.Get(spec.KindService, plan.Primary) != primary ||
			s.store.Get(spec.KindService, svc.Name) != candidate {
			return store.ErrConflict
		}
		return nil
	}
	b := &store.Batch{Atomic: true, Ops: []store.Op{op}, BeforeAppend: check}
	if err := check(); err != nil {
		return plan, nil, err
	}
	return plan, b, s.store.CheckRollouts(b.Ops)
}

func stageTarget(o *spec.Object) bool {
	return o != nil && o.Owner == "" && o.Set == "" && o.Labels["gitset"] == "" && o.GitCommit == "" && !o.GitHold && o.PreviewUntil.IsZero()
}
