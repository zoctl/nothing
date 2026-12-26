package server

import (
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

const accessPath = "/v1/auth/can-i"

// AccessPath only accepts operations we know how to check. Never let the
// caller supply a request path, another identity or arbitrary headers.
func AccessPath(action, resource string) (string, error) {
	if method, _ := accessTarget(action, resource); method == "" {
		return "", errors.New("unsupported action or resource")
	}
	return accessPath + "?action=" + url.QueryEscape(action) + "&resource=" + url.QueryEscape(resource), nil
}

func accessTarget(action, resource string) (string, string) {
	switch action {
	case "preview":
		if app, digest := previewScope(resource); app != "" && digest != "" {
			return "POST", PreviewPath
		}
	case "admin":
		if ns, ok := strings.CutPrefix(resource, "namespace/"); ok && spec.ValidName(ns, 63) == nil {
			return "POST", "/v1/namespaces/" + ns + "/apply"
		}
	case "get":
		if resource == "audit" || validObserverReads([]string{resource}) {
			return "GET", "/v1/" + resource
		}
	case "stage":
		if path := deploymentPath(resource); path != "" {
			return "POST", path
		}
	case "deploy":
		if path := DeployPath(resource); path != "" {
			return "POST", path
		}
	case "scale":
		if path := ScalePath(resource); path != "" {
			return "POST", path
		}
	case "promote":
		if path := promotionTarget(resource); path != "" {
			return "POST", path
		}
	case "rollback":
		if path := rollbackTarget(resource); path != "" {
			return "POST", path
		}
	case "run":
		if path := workflowStartTarget(resource); path != "" {
			return "POST", path
		}
	case "watch":
		if resource == "assignments" {
			return "GET", "/v1/watch"
		}
	case "export":
		if resource == "snapshot" {
			return "POST", "/v1/snapshot"
		}
	}
	kind, name, _ := strings.Cut(resource, "/")
	kind, ok := spec.KnownKind(kind)
	if !ok || spec.ValidName(name, 63) != nil {
		return "", ""
	}
	switch {
	case action == "get":
		return "GET", "/v1/objects/" + kind + "/" + name
	case action == "deploy" && kind == spec.KindService, action == "apply" && slices.Contains(spec.Applied, kind):
		return "POST", "/v1/apply"
	case action == "stage" && kind == spec.KindRoute && len(name) <= 24:
		return "POST", StagePath
	case action == "preempt" && kind == spec.KindInstance:
		return "POST", PreemptPath
	case action == "reveal" && kind == spec.KindSecret:
		return "GET", "/v1/objects/Secret/" + name + "?reveal=1"
	case action == "push" && kind == spec.KindWorkflow && len(name) <= spec.MaxWorkflowName:
		return "POST", pushPath(name)
	case action == "run" && kind == spec.KindWorkflow:
		return "POST", "/v1/workflows/" + name + "/run"
	case action == "heartbeat" && kind == spec.KindNode:
		return "POST", "/v1/nodes/" + name + "/heartbeat"
	case action == "report" && kind == spec.KindNode:
		return "POST", "/v1/nodes/" + name + "/status"
	}
	return "", ""
}

// Authenticated wraps the server and local agent APIs. Answer scope checks
// here, outside all dispatch paths, including the direct worker and backup
// handlers. A check must never run the operation or read the target object.
func (s *Server) Authenticated(h http.Handler) http.Handler {
	next := s.WithBackup(s.WithWorkers(authorize(s.operatorPolicy(), h)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != accessPath {
			next.ServeHTTP(w, r)
			return
		}
		s.checkAccess(w, r)
	})
}

func (s *Server) checkAccess(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.TLS == nil || s.cfg.Scheme != "https" || !clusterKey(s.cfg.Token) {
		writeErr(w, http.StatusForbidden, errors.New("access checks require TLS and cluster authentication"))
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" || len(r.Header.Values("Authorization")) != 1 {
		writeErr(w, http.StatusUnauthorized, errors.New("need one bearer token"))
		return
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if r.Method != "GET" || r.URL.RawPath != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0 ||
		err != nil || len(q) != 2 || len(q["action"]) != 1 || len(q["resource"]) != 1 {
		writeErr(w, http.StatusBadRequest, errors.New("expected GET with action and resource"))
		return
	}
	method, path := accessTarget(q.Get("action"), q.Get("resource"))
	if method == "" {
		writeErr(w, http.StatusBadRequest, errors.New("unsupported action or resource"))
		return
	}
	path, query, _ := strings.Cut(path, "?")
	target := &http.Request{Method: method, URL: &url.URL{Path: path, RawQuery: query}, TLS: r.TLS, Header: r.Header}
	var allowed bool
	switch {
	case !s.delegationTLS() && (strings.HasPrefix(token, PromoterPrefix) ||
		strings.HasPrefix(token, observerPrefix) && leaderObserverPath(path)):
		allowed = false
	case q.Get("action") == "admin" && (!s.delegationTLS() || len(s.cfg.Namespaces[strings.TrimPrefix(q.Get("resource"), "namespace/")].Services) == 0):
		allowed = false
	case strings.HasPrefix(path, StagePath+"/") && s.cfg.StageSigner == nil:
		allowed = false
	case path == "/v1/snapshot":
		allowed = s.snapshotAuthorized(target)
	case IsWorkerToken(token):
		name := s.workerName(target, token)
		allowed = name != "" && s.workerOperation(target, name) != nil
	default:
		g, err := s.operatorPolicy()(target)
		allowed = err == nil && (q.Get("action") != "push" || g.push.name != "")
		if allowed && path == PreviewPath && g.push.name != "" {
			app, digest := previewScope(q.Get("resource"))
			allowed = g.push.app == app && g.push.preview == digest
		}
		if allowed && strings.HasPrefix(path, scalePrefix) {
			allowed = s.allowsScale(path, g.promoter)
		}
		if allowed && strings.HasPrefix(path, deployPrefix) {
			allowed = s.allowsDeploy(path, g.promoter)
		}
	}
	writeJSON(w, 0, map[string]bool{"allowed": allowed})
}
