package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

// GitSource reads one fixed local directory at a single commit per call.
// The browser doesn't choose a repository, revision, path or set.
type GitSource struct {
	Set        string
	ShowValues bool
	GitHub     *GitHubLinks
	Read       func(context.Context) (string, []*spec.Object, error)
	Draft      DraftFunc
}

// GitHubLinks contains only public URL components, never the local checkout path.
type GitHubLinks struct {
	Repo string `json:"repo"`
	Base string `json:"base"`
	Dir  string `json:"dir"`
}

type gitComparison struct {
	GitHub      *GitHubLinks    `json:"github,omitempty"`
	CanSubmit   bool            `json:"canSubmit,omitempty"`
	Set         string          `json:"gitset"`
	Commit      string          `json:"commit"`
	Time        time.Time       `json:"time"`
	Matching    int             `json:"matching"`
	Differences []gitDifference `json:"differences"`
}

type gitDifference struct {
	Object   string   `json:"object"`
	Result   string   `json:"result"`
	Recorded string   `json:"recorded,omitempty"`
	Held     bool     `json:"held,omitempty"`
	Fields   []string `json:"fields,omitempty"`
}

func registerGit(m *http.ServeMux, c *api.Client, source *GitSource) {
	// Serialize comparisons and approvals so a new base invalidates old previews.
	var busy sync.Mutex
	var review prReview
	enabled := source.GitHub != nil && source.Draft != nil
	if enabled {
		m.HandleFunc("POST /git-pr/{step}", func(w http.ResponseWriter, r *http.Request) {
			if !busy.TryLock() {
				http.Error(w, "Git operation already running", http.StatusTooManyRequests)
				return
			}
			defer busy.Unlock()
			review.handle(w, r, source)
		})
	}
	m.HandleFunc("GET /git-drift", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			http.Error(w, "Git drift takes no arguments", http.StatusBadRequest)
			return
		}
		if !busy.TryLock() {
			http.Error(w, "Git comparison already running", http.StatusTooManyRequests)
			return
		}
		defer busy.Unlock()
		data, err := source.compare(r.Context(), c)
		if enabled {
			if err != nil || len(data.Commit) != 40 {
				review = prReview{}
			} else {
				data.CanSubmit = true
				if review.commit != data.Commit {
					review = prReview{commit: data.Commit}
				}
			}
		}
		respond(w, data, err)
	})
}

func (s *GitSource) compare(ctx context.Context, c *api.Client) (*gitComparison, error) {
	commit, objects, err := s.Read(ctx)
	if err != nil || !spec.ValidGitID(commit) || len(objects) == 0 {
		return nil, errors.New("cannot read Git manifests at HEAD")
	}
	want := make(map[string]*spec.Object, len(objects))
	for _, o := range objects {
		if o == nil || !slices.Contains(spec.GitKinds, o.Kind) || o.Labels["gitset"] != s.Set || want[o.Ref()] != nil || spec.ValidName(o.Name, 63) != nil {
			return nil, errors.New("invalid Git inventory or wrong gitset label")
		}
		want[o.Ref()] = o
	}
	// Don't combine inventories from servers at different replication points.
	// A failure after the first list means the whole comparison must restart.
	var reader *api.Client
	for _, addr := range c.Addrs {
		one := &api.Client{Addrs: []string{addr}, Token: c.Token, HTTP: c.HTTP}
		var st struct {
			CaughtUp bool `json:"caught_up"`
		}
		if err := one.DoWithin(ctx, 3*time.Second, http.MethodGet, "/v1/status", nil, &st); err == nil && st.CaughtUp {
			reader = one
			break
		}
	}
	if reader == nil {
		return nil, errors.New("cannot confirm server catch-up")
	}
	r := &gitComparison{Set: s.Set, GitHub: s.GitHub, Commit: commit, Time: time.Now().UTC(), Differences: []gitDifference{}}
	// Read all names to distinguish a missing object from a collision with
	// another set. No dry apply: don't send Git manifests to the cluster.
	for _, kind := range spec.GitKinds {
		list, err := diagnostic.List[json.RawMessage, struct{}](ctx, reader, kind)
		if err != nil {
			return nil, diagnostic.ReadError("Git drift", kind, err)
		}
		for _, live := range list {
			if spec.ValidName(live.Name, 63) != nil || live.UID == 0 || live.Version < live.UID {
				return nil, errors.New("invalid live inventory")
			}
			ref := live.Ref()
			o := want[ref]
			if o == nil && live.Labels["gitset"] != s.Set {
				continue
			}
			delete(want, ref)
			d := gitDifference{Object: ref}
			switch {
			case live.Labels["gitset"] != s.Set || live.Owner != "" || !live.PreviewUntil.IsZero():
				d.Result = "Ownership conflict"
			case o == nil:
				d.Result = "Orphan"
			default:
				d.Fields, err = gitFields(o, live.Spec, live.Labels, s.ShowValues)
				if err != nil {
					return nil, err
				}
				switch {
				case len(d.Fields) > 0:
					d.Result = "Changed"
				case live.GitCommit != commit || live.GitHold:
					d.Result = "Source only"
				default:
					r.Matching++
					continue
				}
			}
			if live.Labels["gitset"] == s.Set {
				if live.GitCommit != "" && !spec.ValidGitID(live.GitCommit) {
					return nil, errors.New("invalid recorded Git revision")
				}
				d.Recorded, d.Held = live.GitCommit, live.GitHold
			}
			r.Differences = append(r.Differences, d)
		}
	}
	for ref := range want {
		r.Differences = append(r.Differences, gitDifference{Object: ref, Result: "Missing from cluster"})
	}
	slices.SortFunc(r.Differences, func(a, b gitDifference) int { return strings.Compare(a.Object, b.Object) })
	return r, nil
}

var gitTypes = map[string]reflect.Type{
	spec.KindService:  reflect.TypeFor[spec.ServiceSpec](),
	spec.KindConfig:   reflect.TypeFor[spec.ConfigSpec](),
	spec.KindRoute:    reflect.TypeFor[spec.RouteSpec](),
	spec.KindSchedule: reflect.TypeFor[spec.ScheduleSpec](),
	spec.KindWorkflow: reflect.TypeFor[spec.WorkflowSpec](),
}

func gitFields(want *spec.Object, live json.RawMessage, labels map[string]string, showValues bool) ([]string, error) {
	var fields []string
	if !maps.Equal(want.Labels, labels) {
		fields = append(fields, "labels")
	}
	var docs [2]map[string]any
	for i, raw := range []json.RawMessage{want.Spec, live} {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		if d.Decode(&docs[i]) != nil || docs[i] == nil {
			return nil, errors.New("cannot compare Git and live specs")
		}
	}
	return diffFields(fields, "spec", gitTypes[want.Kind], docs[0], docs[1], showValues), nil
}

// Only emit paths from Go JSON tags, never names from the input. A map,
// list or unknown schema is one opaque change, even when it contains objects.
func diffFields(out []string, path string, typ reflect.Type, want, live map[string]any, showValues bool) []string {
	if reflect.DeepEqual(want, live) {
		return out
	}
	if typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	if typ == nil || typ.Kind() != reflect.Struct {
		return append(out, path)
	}
	start := len(out)
	for _, f := range reflect.VisibleFields(typ) {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "" || name == "-" {
			continue
		}
		a, hasA := want[name]
		b, hasB := live[name]
		delete(want, name)
		delete(live, name)
		if hasA == hasB && reflect.DeepEqual(a, b) {
			continue
		}
		key := path + "." + name
		if showValues && slices.Contains(policyFields[typ], name) {
			before := policyValue(f.Type, b, hasB)
			after := policyValue(f.Type, a, hasA)
			if before != "" && after != "" {
				out = append(out, key+" (live: "+before+", Git: "+after+")")
				continue
			}
		}
		x, xok := a.(map[string]any)
		y, yok := b.(map[string]any)
		switch {
		case !hasA:
			out = append(out, key+" (live only)")
		case !hasB:
			out = append(out, key+" (Git only)")
		case xok && yok:
			out = diffFields(out, key, f.Type, x, y, showValues)
		default:
			out = append(out, key)
		}
	}
	if !reflect.DeepEqual(want, live) {
		return append(out[:start], path)
	}
	return out
}

// Opt in by parent type and JSON tag. A numeric-looking env, Config or
// Workflow input must never become visible just because it has the same name.
var policyFields = map[reflect.Type][]string{
	reflect.TypeFor[spec.ServiceSpec]():  {"replicas", "minAvailable", "every", "stable", "preemptible"},
	reflect.TypeFor[spec.Resources]():    {"cpu", "memory", "disk", "iops"},
	reflect.TypeFor[spec.Limit]():        {"cpu", "memory"},
	reflect.TypeFor[spec.Rollout]():      {"surge", "unavailable", "minReady"},
	reflect.TypeFor[spec.RolloutGuard](): {"timeout", "observe"},
	reflect.TypeFor[spec.RouteSpec]():    {"canaryPercent", "grpc"},
	reflect.TypeFor[spec.RouteLimits]():  {"requestsPerSecond", "burst", "maxInFlight", "backendTimeout", "failureThreshold", "openFor"},
	reflect.TypeFor[spec.ScheduleSpec](): {"keep", "suspend"},
	reflect.TypeFor[spec.WorkflowSpec](): {"parallel", "keep", "keepFor", "deadline", "workspace", "dedicatedWorker"},
}

// Format the declared type only. Empty means path only on both sides.
func policyValue(typ reflect.Type, v any, present bool) string {
	if !present {
		return "unset"
	}
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	switch typ {
	case reflect.TypeFor[int](), reflect.TypeFor[int32]():
		if n, ok := v.(json.Number); ok {
			if i, err := strconv.ParseInt(n.String(), 10, typ.Bits()); err == nil && i >= 0 {
				return strconv.FormatInt(i, 10)
			}
		}
	case reflect.TypeFor[bool]():
		if b, ok := v.(bool); ok {
			return strconv.FormatBool(b)
		}
	case reflect.TypeFor[spec.Duration]():
		if s, ok := v.(string); ok {
			if d, err := time.ParseDuration(s); err == nil && d >= 0 && d.String() == s {
				return d.String()
			}
		}
	}
	return ""
}
