package server

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

func (s *Server) handleRotation(w http.ResponseWriter, req *http.Request, term uint64, _ bool) {
	pin, ok := api.ParseRotationRead(strings.TrimPrefix(req.URL.Path, "/v1/"))
	if !ok || req.URL.RawPath != "" || req.URL.RawQuery != "" || req.URL.ForceQuery {
		writeErr(w, 400, errors.New("expected rotation/NAME/VERSION"))
		return
	}
	// Read all three kinds at the same index. Never unseal the Secret.
	objects, _ := s.store.ListKinds(spec.KindSecret, spec.KindNode, spec.KindInstance)
	matched := false
	for _, o := range objects[spec.KindSecret] {
		if o.Name == pin.Name && o.Version == pin.Version {
			matched = true
			break
		}
	}
	if !matched {
		writeErr(w, 409, errors.New("no matching Secret version"))
		return
	}
	nodes := make([]*spec.Node, 0, len(objects[spec.KindNode]))
	for _, o := range objects[spec.KindNode] {
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		if err != nil {
			writeErr(w, 500, errors.New("incomplete rotation view"))
			return
		}
		nodes = append(nodes, n)
	}
	var consumers []diagnostic.Consumer
	for _, o := range objects[spec.KindInstance] {
		in, err := spec.Decode[spec.InstanceSpec, spec.InstanceStatus](o)
		if err != nil {
			writeErr(w, 500, errors.New("incomplete rotation view"))
			return
		}
		consumers = append(consumers, diagnostic.SecretConsumers(in, pin.Name, pin.Version)...)
	}
	fresh := make(map[string]bool, len(nodes))
	active := s.activeWorkers()
	s.mu.Lock()
	now := time.Now()
	for _, n := range nodes {
		fresh[n.Name] = s.heartbeatFreshLocked(n, term, now, active)
	}
	s.mu.Unlock()
	result := rotationCounts(pin, consumers, fresh)
	current := s.store.Get(spec.KindSecret, pin.Name)
	if term != s.raft.ReadyTerm() || req.Context().Err() != nil || current == nil || current.Version != pin.Version {
		writeErr(w, 503, errors.New("retry rotation check"))
		return
	}
	writeJSON(w, 0, result)
}

func rotationCounts(pin api.SecretRevision, consumers []diagnostic.Consumer, fresh map[string]bool) api.RotationResult {
	r := api.RotationResult{SecretRevision: pin}
	for _, c := range consumers {
		switch {
		case c.Task == "":
			r.Files++
		case !fresh[c.Node] || c.Launch == 0 || c.Launch > pin.Version:
			r.Unknown++
		case c.Launch == pin.Version:
			r.Current++
		default:
			r.Earlier++
		}
	}
	return r
}
