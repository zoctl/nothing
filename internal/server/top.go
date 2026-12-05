package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/zoctl/nothing/internal/node"
	"github.com/zoctl/nothing/internal/spec"
)

// TopNode is one node's answer to GET /v1/top: its usage, or why there's
// none.
type TopNode struct {
	Node  string      `json:"node"`
	Usage *node.Usage `json:"usage,omitempty"`
	Error string      `json:"error,omitempty"`
}

// topTimeout bounds how long one node may take; a slow one shows its
// error instead of holding up the rest.
const topTimeout = 3 * time.Second

// handleTop asks every ready node's agent for its usage at once.
func (s *Server) handleTop(w http.ResponseWriter, r *http.Request) {
	nodes := s.list(spec.KindNode)
	out := make([]TopNode, len(nodes))
	var wg sync.WaitGroup
	for k, o := range nodes {
		out[k].Node = o.Name
		n, err := spec.Decode[spec.NodeSpec, spec.NodeStatus](o)
		switch {
		case err != nil:
			out[k].Error = err.Error()
			continue
		case !n.Status.Ready:
			out[k].Error = "not ready"
			continue
		case n.Status.Address == "":
			out[k].Error = "no agent address"
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			u, err := s.agentUsage(r.Context(), n.Status.Address, r.Header.Get("Authorization"))
			if err != nil {
				out[k].Error = err.Error()
				return
			}
			out[k].Usage = u
		}()
	}
	wg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].Node < out[j].Node })
	writeJSON(w, s.store.Index(), out)
}

func (s *Server) agentUsage(ctx context.Context, addr, auth string) (*node.Usage, error) {
	ctx, cancel := context.WithTimeout(ctx, topTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.Scheme+"://"+addr+"/v1/agent/top", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", auth)
	resp, err := s.cfg.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("agent: %s", resp.Status)
	}
	var u node.Usage
	if err := json.Unmarshal(body, &u); err != nil {
		return nil, fmt.Errorf("agent: %v", err)
	}
	return &u, nil
}
