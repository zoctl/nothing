package server

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

const maxPushTTL = 24 * time.Hour

type pushKey struct{}
type pushGrant struct {
	name            string
	expires         int64
	uid, generation uint64
	app, preview    string // exact approval, mutually exclusive with a Workflow pin
}

func pushPath(workflow string) string { return "/v1/workflows/" + workflow + "/push" }

// Status updates change the Workflow version on each build. Bind the hook
// to a generation instead, and to the UID in case the name is reused.
func pushScope(scope string) (string, pushGrant) {
	f := strings.SplitN(scope, "/", 5)
	if len(f) != 4 || f[0] != "workflow" || spec.ValidName(f[1], spec.MaxWorkflowName) != nil {
		return "", pushGrant{}
	}
	var g pushGrant
	for i, pin := range []*uint64{&g.uid, &g.generation} {
		n, err := strconv.ParseUint(f[i+2], 10, 64)
		if err != nil || n == 0 || strconv.FormatUint(n, 10) != f[i+2] {
			return "", pushGrant{}
		}
		*pin = n
	}
	return f[1], g
}

// A preview hook is authorized for one plan, not any image from the repository.
func previewScope(scope string) (string, string) {
	rest, ok := strings.CutPrefix(scope, "preview/")
	app, digest, _ := strings.Cut(rest, "/")
	if !ok || spec.ValidName(app, 20) != nil || !hex256(digest) {
		return "", ""
	}
	return app, digest
}

// PreviewTarget only checks the advertised scope. The leader checks the signature.
func PreviewTarget(credential string) (string, string) {
	if !strings.HasPrefix(credential, api.PushPrefix) || len(credential) > 320 {
		return "", ""
	}
	_, scope, _ := strings.Cut(credential, "~")
	return previewScope(scope)
}

func PushToken(token, name, scope string, ttl time.Duration) (string, error) {
	if !clusterKey(token) {
		return "", errors.New("hook mint requires the cluster token")
	}
	if spec.ValidName(name, 63) != nil {
		return "", errors.New("hook name must be a lower-case DNS label of up to 63 characters")
	}
	app, _ := previewScope(scope)
	if workflow, _ := pushScope(scope); workflow == "" && app == "" {
		return "", errors.New("expected workflow/NAME/UID/GENERATION or preview/APP/APPROVAL")
	}
	if ttl < time.Second || ttl > maxPushTTL || ttl%time.Second != 0 {
		return "", errors.New("hook ttl must be whole seconds from 1s to 24h")
	}
	now := time.Now()
	return signNamed(token, api.PushPrefix, name, "~"+scope, now.Unix(), now.Add(ttl).Unix()) + "~" + scope, nil
}

// PushWorkflow only identifies the intended hook. The server verifies the signature.
func PushWorkflow(credential string) string {
	if !strings.HasPrefix(credential, api.PushPrefix) || len(credential) > 320 {
		return ""
	}
	_, scope, _ := strings.Cut(credential, "~")
	workflow, _ := pushScope(scope)
	return workflow
}

func (s *Server) pushPolicy(r *http.Request, credential string) (grant, error) {
	invalid := errors.New("invalid push request")
	if !s.cfg.Audit || !s.delegationTLS() || r.TLS == nil || len(r.Header.Values("Authorization")) != 1 ||
		r.Method != "POST" || r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.ForceQuery ||
		r.ContentLength < 0 || r.ContentLength > 4096 || len(r.TransferEncoding) != 0 || len(credential) > 320 {
		return grant{}, invalid
	}
	base, scope, _ := strings.Cut(credential, "~")
	workflow, g := pushScope(scope)
	permission := "push/" + workflow
	if app, digest := previewScope(scope); app != "" && r.URL.Path == PreviewPath {
		g.app, g.preview = app, digest
		permission = "preview/" + app
	} else if workflow == "" || r.URL.Path != pushPath(workflow) || r.ContentLength > 128 {
		return grant{}, invalid
	}
	g.name, g.expires = verifyNamed(s.cfg.Token, base, api.PushPrefix, "~"+scope, time.Now().Unix(), maxPushTTL)
	if g.name == "" {
		return grant{}, invalid
	}
	return grant{push: g, permission: permission}, nil
}

func (g pushGrant) sameBuild(run *spec.WorkflowRun, wf *spec.Workflow, commit string) bool {
	if run.UID <= g.uid || run.Spec.Generation != g.generation || len(run.Spec.Inputs) != len(wf.Spec.Inputs) || run.Spec.Inputs["ref"] != commit {
		return false
	}
	for key, value := range wf.Spec.Inputs {
		if got, ok := run.Spec.Inputs[key]; !ok || key != "ref" && got != value {
			return false
		}
	}
	return true
}

func (s *Server) handlePush(w http.ResponseWriter, r *http.Request) {
	g, ok := r.Context().Value(pushKey{}).(pushGrant)
	if !ok {
		writeErr(w, http.StatusForbidden, errors.New("push grant required"))
		return
	}
	var commit string
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128))
	if d.Decode(&commit) != nil || d.Decode(new(any)) != io.EOF || !spec.ValidGitID(commit) || strings.Trim(commit, "0") == "" {
		writeErr(w, http.StatusBadRequest, errors.New("expected a full Git commit ID"))
		return
	}
	req := ctrl.StartRequest{By: "push " + g.name, Inputs: map[string]string{"ref": commit}, Key: "git:" + commit}
	out, code, err := s.startRun(r.Context(), r.PathValue("name"), req, nil)
	if err != nil {
		writeErr(w, code, err)
		return
	}
	writeJSON(w, s.store.Index(), out)
}
