// Package web serves the operator UI behind an authenticating Unix socket proxy.
package web

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

//go:embed index.html app.js style.css
var assets embed.FS

// Sources are optional and fixed by the operator, never by a browser request.
type Sources struct {
	Metrics string
	Git     *GitSource
	Backup  func() diagnostic.BackupStatus
	Audit   bool
}

func Serve(ctx context.Context, c *api.Client, socket, origin string, sources Sources) error {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || origin != "https://"+u.Host || !filepath.IsAbs(socket) || c.Token == "" || len(c.Addrs) == 0 {
		return errors.New("web requires -origin https://HOST, -socket /absolute/path and cluster credentials")
	}
	// Don't follow a redirect with cluster credentials. The API forwards writes itself.
	c.HTTP.CheckRedirect = noRedirect
	return ServePrivate(ctx, socket, handler(c, origin, sources))
}

// ServePrivate listens only on a Unix socket in the service's private directory.
func ServePrivate(ctx context.Context, socket string, h http.Handler) error {
	if !filepath.IsAbs(socket) || filepath.Clean(socket) != socket {
		return errors.New("expected an absolute socket path")
	}
	dir, err := os.Stat(filepath.Dir(socket))
	if err != nil || !dir.IsDir() || dir.Mode().Perm()&0027 != 0 {
		return errors.New("expected a private socket directory (0750 or stricter)")
	}
	l, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer l.Close()
	if err = os.Chmod(socket, 0660); err != nil {
		return err
	}
	s := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: time.Minute}
	stop := context.AfterFunc(ctx, func() { s.Close() })
	defer stop()
	if err = s.Serve(l); errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func handler(c *api.Client, origin string, sources Sources) http.Handler {
	m := http.NewServeMux()
	for _, file := range []string{"index.html", "app.js", "style.css"} {
		path := "/" + file
		if file == "index.html" {
			path = "/{$}"
		}
		m.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) { http.ServeFileFS(w, r, assets, file) })
	}
	m.HandleFunc("GET /state", func(w http.ResponseWriter, r *http.Request) {
		// Keep a down node or one unreadable kind from hiding the rest of the cluster.
		out := map[string]any{}
		failures := map[string]string{}
		var mu sync.Mutex
		var group sync.WaitGroup
		read := func(key, path string) {
			group.Go(func() {
				var data json.RawMessage
				err := c.DoWithin(r.Context(), 5*time.Second, "GET", path, nil, &data)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failures[key] = err.Error()
					return
				}
				out[key] = data
			})
		}
		read("raft", "/v1/status")
		read("top", "/v1/top")
		for _, kind := range spec.Kinds {
			read(kind, "/v1/objects/"+kind)
		}
		group.Wait()
		// Summarize the same Node list the page displays, not a second read.
		if raw, ok := out[spec.KindNode].(json.RawMessage); ok {
			var nodes []spec.Node
			if json.Unmarshal(raw, &nodes) == nil {
				states := make(map[string]string, len(nodes))
				for i := range nodes {
					states[nodes[i].Name] = spec.UpgradeStatus(&nodes[i])
				}
				out["upgrades"] = states
			}
		}
		// Derive graph edges from the same revision as the displayed Service.
		if raw, ok := out[spec.KindService].(json.RawMessage); ok {
			var services []spec.Service
			if json.Unmarshal(raw, &services) == nil {
				inputs := make(map[string][]string, len(services))
				for i := range services {
					inputs[services[i].Ref()] = diagnostic.ServiceInputs(&services[i])
				}
				out["serviceInputs"] = inputs
			} else {
				failures["Topology"] = "Service inputs unavailable"
			}
		}
		out["errors"] = failures
		out["history"] = sources.Metrics != ""
		out["audit"] = sources.Audit
		if sources.Git != nil {
			out["gitset"] = sources.Git.Set
			if sources.Git.GitHub != nil {
				out["gitPR"] = true
			}
		}
		if sources.Backup != nil {
			out["backup"] = sources.Backup()
		}
		respond(w, out, nil)
	})
	if sources.Git != nil {
		registerGit(m, c, sources.Git)
	}
	m.HandleFunc("GET /report/{cmd}", report(c))
	m.HandleFunc("GET /report/{cmd}/{kind}/{name}", report(c))
	if sources.Audit {
		m.HandleFunc("GET /audit", audit(c))
	}
	m.HandleFunc("GET /events", events(c))
	m.HandleFunc("GET /events/{kind}/{name}", events(c))
	m.HandleFunc("GET /history", history(sources.Metrics))
	m.HandleFunc("POST /simulate", simulate(c))
	m.HandleFunc("GET /detail/{kind}/{name}", func(w http.ResponseWriter, r *http.Request) {
		k, n := r.PathValue("kind"), r.PathValue("name")
		if !slices.Contains(spec.Kinds, k) || spec.ValidName(n, 253) != nil {
			http.NotFound(w, r)
			return
		}
		var o spec.Object
		_, err := c.Get(r.Context(), "/v1/objects/"+k+"/"+n, &o)
		respond(w, o, err)
	})
	m.HandleFunc("GET /logs/{name}", func(w http.ResponseWriter, r *http.Request) {
		n := r.PathValue("name")
		if spec.ValidName(n, 253) != nil {
			http.NotFound(w, r)
			return
		}
		q := url.Values{"lines": {"100"}, "follow": {"1"}}
		if run := r.URL.Query().Get("run"); run != "" {
			q.Set("run", run)
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		// A quiet task might send no bytes at all. Send headers before the
		// proxy times out, but preserve immediate errors as HTTP errors.
		f := &stream{ResponseWriter: w}
		timer := time.AfterFunc(5*time.Second, f.open)
		err := c.Do(r.Context(), "GET", "/v1/instances/"+n+"/logs?"+q.Encode(), nil, f)
		timer.Stop()
		f.first.Do(func() {
			if err != nil {
				respond(w, nil, err)
			}
		})
	})
	m.HandleFunc("POST /change", func(w http.ResponseWriter, r *http.Request) {
		var a change
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
		d.DisallowUnknownFields()
		if d.Decode(&a) != nil || d.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid request", 400)
			return
		}
		method, path, body, err := a.request()
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		// Never replay a launch on another server after an ambiguous failure.
		once := api.Client{Addrs: c.Addrs[:1], Token: c.Token, HTTP: c.HTTP}
		var result json.RawMessage
		err = once.Do(r.Context(), method, path, body, &result)
		respond(w, result, err)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		if r.Method != "GET" && (r.Method != "POST" || r.Header.Get("Origin") != origin || r.Header.Get("Content-Type") != "application/json") {
			http.Error(w, "forbidden", 403)
			return
		}
		limit := 15 * time.Second
		if strings.HasPrefix(r.URL.Path, "/logs/") {
			limit = 15 * time.Minute
		}
		ctx, cancel := context.WithTimeout(r.Context(), limit)
		defer cancel()
		m.ServeHTTP(w, r.WithContext(ctx))
	})
}

type stream struct {
	http.ResponseWriter
	first sync.Once
}

func (f *stream) open() {
	f.first.Do(func() { _ = http.NewResponseController(f.ResponseWriter).Flush() })
}

func (f *stream) Write(b []byte) (int, error) {
	f.open()
	n, err := f.ResponseWriter.Write(b)
	if err == nil {
		err = http.NewResponseController(f.ResponseWriter).Flush()
	}
	return n, err
}

func respond(w http.ResponseWriter, data any, err error) {
	if err != nil {
		code := 502
		var e *api.Error
		if errors.As(err, &e) && e.Status >= 400 {
			code = e.Status
		}
		http.Error(w, err.Error(), code)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}

type change struct {
	Action, Kind, Name, Document, Job, Key string
	Generation                             uint64
	UID, Version                           uint64
	Weight                                 int
	Node                                   spec.NodeSpec
	Inputs                                 map[string]string
	Priority                               int
}

func (a change) request() (string, string, any, error) {
	k, n := a.Kind, a.Name
	invalid := errors.New("unsupported action or target")
	if a.Action == "apply" || a.Action == "preview" {
		objs, err := spec.ParseYAML([]byte(a.Document))
		if err != nil {
			return "", "", nil, err
		}
		if len(objs) != 1 || objs[0].Kind == spec.KindSecret {
			return "", "", nil, errors.New("provide one object; manage secret values with the CLI")
		}
		o := objs[0]
		if (a.Generation != 0 || k != "" || n != "") && (k != o.Kind || n != o.Name) {
			return "", "", nil, errors.New("cannot rename or change kind")
		}
		path := fmt.Sprintf("/v1/apply?generation=%d", a.Generation)
		if a.Action == "preview" {
			path += "&dry=1"
		}
		return "POST", path, o, nil
	}
	if spec.ValidName(n, 253) != nil {
		return "", "", nil, invalid
	}
	p := "/v1/objects/" + k + "/" + n
	if slices.Contains(spec.Applied, k) && k != spec.KindSecret {
		switch a.Action {
		case "delete":
			return "DELETE", p, nil, nil
		case "rollback":
			path, err := api.RestorePath(k, n, a.UID, a.Version, a.Generation)
			return "POST", path, nil, err
		}
	}
	switch k + "/" + a.Action {
	case "Route/promote":
		if a.Version == 0 || a.Weight < 1 || a.Weight > 100 {
			return "", "", nil, invalid
		}
		return "POST", fmt.Sprintf("/v1/routes/%s/promote/%d/%d", n, a.Version, a.Weight), nil, nil
	case "Node/save":
		return "POST", "/v1/nodes/" + n + "/spec", a.Node, nil
	case "Node/inspect", "Node/collect":
		path := "/v1/nodes/" + n + "/gc"
		if a.Action == "inspect" {
			path += "?dry=1"
		}
		return "POST", path, nil, nil
	case "Job/cancel":
		return "POST", "/v1/jobs/" + n + "/cancel", nil, nil
	case "Schedule/start":
		return "POST", "/v1/schedules/" + n + "/run", nil, nil
	case "Workflow/start":
		return "POST", "/v1/workflows/" + n + "/run", map[string]any{"inputs": a.Inputs, "key": a.Key, "priority": a.Priority}, nil
	case "Run/approve":
		return "POST", "/v1/runs/" + n + "/approve?job=" + url.QueryEscape(a.Job), nil, nil
	case "Run/cancel", "Run/rerun":
		return "POST", "/v1/runs/" + n + "/" + a.Action, nil, nil
	case "Run/retry":
		return "POST", "/v1/runs/" + n + "/rerun?failed=1", nil, nil
	}
	return "", "", nil, invalid
}
