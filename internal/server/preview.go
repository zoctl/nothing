package server

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
	"github.com/zoctl/nothing/internal/store"
)

const PreviewPath = "/v1/previews"
const ClosePreviewPath = PreviewPath + "/close"

type PreviewLifetime struct {
	Name  string    `json:"name"`
	UID   uint64    `json:"uid,string"`
	Until time.Time `json:"previewUntil"`
}

type PreviewClosed struct {
	PreviewLifetime
	Closed bool `json:"closed"`
}

type PreviewRequest struct {
	App      string        `json:"app"`
	PR       int           `json:"pr"`
	Domain   string        `json:"domain"`
	Image    string        `json:"image"`
	TTL      spec.Duration `json:"ttl"`
	Approval string        `json:"approval,omitempty"`
}

type PreviewPlan struct {
	Service  *spec.Object  `json:"service"`
	Route    *spec.Object  `json:"route"`
	TTL      spec.Duration `json:"ttl"`
	Approval string        `json:"approval,omitempty"`
}

type PreviewCreated struct {
	Name     string    `json:"name"`
	UID      uint64    `json:"uid"`
	Until    time.Time `json:"previewUntil"`
	Approval string    `json:"approval"`
}

var previewRepo = regexp.MustCompile(`^[a-z0-9]+([._/-][a-z0-9]+)*$`)

func previewDomain(s string) bool {
	if !strings.Contains(s, ".") || len(s) > 253 {
		return false
	}
	for part := range strings.SplitSeq(s, ".") {
		if spec.ValidName(part, 63) != nil {
			return false
		}
	}
	return true
}

// Plan runs on both ends. An older CLI cannot approve different server
// defaults, and the server never accepts arbitrary objects in a preview.
func (p PreviewRequest) Plan() (PreviewPlan, error) {
	var plan PreviewPlan
	if spec.ValidName(p.App, 20) != nil || p.PR < 1 || p.PR > 999999999 {
		return plan, errors.New("preview needs an app DNS label up to 20 characters and a PR number 1..999999999")
	}
	if p.TTL.D() < time.Minute || p.TTL.D() > 24*time.Hour {
		return plan, errors.New("preview ttl must be 1m to 24h")
	}
	ref, digest, _ := strings.Cut(p.Image, "@sha256:")
	registry, repo, _ := strings.Cut(ref, "/")
	if len(ref) > 255 || !previewDomain(registry) || !previewRepo.MatchString(repo) || !hex256(digest) || digest == strings.Repeat("0", 64) {
		return plan, errors.New("preview needs registry.example.com/team/app@sha256: followed by a lowercase SHA-256 digest")
	}
	name := fmt.Sprintf("pr-%d-%s-%s", p.PR, p.App, digest[:12])
	host := name + "." + p.Domain
	if !previewDomain(p.Domain) || len(host) > 253 {
		return plan, errors.New("invalid preview domain")
	}
	labels := map[string]string{"preview": p.App, "pr": strconv.Itoa(p.PR)}
	svc := spec.Service{Meta: spec.Meta{Kind: spec.KindService, Name: name, Labels: labels}, Spec: spec.ServiceSpec{Template: spec.Template{
		Run:   spec.Run{Runtime: spec.RuntimeContainerd, Image: p.Image, User: "65534:65534", Env: spec.StringMap{"PORT": "${port.http}"}},
		Ports: []spec.Port{{Name: "http"}}, Ready: &spec.Probe{TCP: true, Port: "http"},
		Placement: spec.Placement{Nodes: spec.Selector{"preview": p.App}},
		Resources: &spec.Resources{CPU: 250, Memory: 256, Limit: &spec.Limit{CPU: 500}},
		Partition: &spec.PartitionPolicy{StopAfter: spec.Duration(time.Minute)},
	}}}
	route := spec.Route{Meta: spec.Meta{Kind: spec.KindRoute, Name: name, Labels: labels}, Spec: spec.RouteSpec{Host: host, Service: name, Port: "http", Path: "/"}}
	plan.Service, plan.Route, plan.TTL = svc.Object(), route.Object(), p.TTL
	for _, o := range []*spec.Object{plan.Service, plan.Route} {
		o.Status = nil
		if err := spec.Check(o); err != nil {
			return plan, err
		}
	}
	data, err := json.Marshal(plan)
	if err != nil {
		return plan, err
	}
	plan.Approval = fmt.Sprintf("%x", sha256.Sum256(data))
	return plan, nil
}

func (s *Server) handlePreview(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || s.cfg.Scheme != "https" || !clusterKey(s.cfg.Token) {
			writeErr(w, http.StatusForbidden, errors.New("previews require a TLS cluster with authentication"))
			return
		}
		s.onLeader(h)(w, r)
	}
}

func (s *Server) handleClosePreview(w http.ResponseWriter, r *http.Request) {
	var p PreviewLifetime
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if r.URL.RawQuery != "" || dec.Decode(&p) != nil || dec.Decode(new(any)) != io.EOF || spec.ValidName(p.Name, 63) != nil || p.UID == 0 || p.Until.IsZero() {
		writeErr(w, 400, errors.New("expected a preview name, UID and expiry"))
		return
	}
	err := s.applyFresh(r.Context(), func() (*store.Batch, error) {
		v, _ := ctrl.Load(s.store)
		b := v.ClosePreview(p.Name, p.UID, p.Until)
		if b == nil {
			return nil, store.ErrConflict
		}
		return b, nil
	})
	if err != nil {
		code := errCode(err)
		if errors.Is(err, store.ErrNotFound) {
			code = 409
		}
		writeErr(w, code, errors.New("could not close preview; check the cluster before retrying"))
		return
	}
	writeJSON(w, s.store.Index(), PreviewClosed{PreviewLifetime: p, Closed: true})
}

func (s *Server) handleCreatePreview(w http.ResponseWriter, r *http.Request) {
	var p PreviewRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if r.URL.RawQuery != "" || dec.Decode(&p) != nil || dec.Decode(new(any)) != io.EOF {
		writeErr(w, 400, errors.New("expected a preview request without query parameters"))
		return
	}
	plan, err := p.Plan()
	if err != nil || p.Approval != plan.Approval {
		writeErr(w, 400, errors.New("invalid or unapproved preview plan"))
		return
	}
	if g, hook := r.Context().Value(pushKey{}).(pushGrant); hook && (g.preview != plan.Approval || g.preview == "" || g.app != p.App) {
		writeErr(w, 403, errors.New("preview grant does not match plan"))
		return
	}
	batch, err := s.createPreview(plan, time.Now().UTC())
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	res, err := s.apply(r.Context(), batch)
	if err != nil {
		writeErr(w, errCode(err), err)
		return
	}
	created := res.Objects[0]
	writeJSON(w, created.UID, PreviewCreated{Name: created.Name, UID: created.UID, Until: created.PreviewUntil, Approval: plan.Approval})
}

func (s *Server) createPreview(plan PreviewPlan, now time.Time) (*store.Batch, error) {
	var target spec.RouteSpec
	if err := json.Unmarshal(plan.Route.Spec, &target); err != nil {
		return nil, err
	}
	routes, index := s.store.List(spec.KindRoute, nil)
	for _, o := range routes {
		var rt spec.RouteSpec
		if json.Unmarshal(o.Spec, &rt) != nil || rt.Host == target.Host || rt.Service == target.Service || rt.CanaryService == target.Service {
			return nil, fmt.Errorf("%w: preview host or backend already referenced", store.ErrConflict)
		}
	}
	until := now.Add(plan.TTL.D())
	svc, route := plan.Service.Clone(), plan.Route.Clone()
	svc.PreviewUntil, route.PreviewUntil = until, until
	// A deleted Service can still have instances under its name. Check for
	// them and for new Routes after pending entries, under the append lock.
	put := store.Put(svc).IfVersion(0)
	put.IfRollout = &store.RolloutRead{}
	return &store.Batch{Atomic: true, Ops: []store.Op{put, store.Put(route).IfVersion(0)}, BeforeAppend: func() error {
		if s.store.KindIndex(spec.KindRoute) != index {
			return fmt.Errorf("%w: route inventory changed", store.ErrConflict)
		}
		return nil
	}}, nil
}
