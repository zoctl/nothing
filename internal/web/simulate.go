package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/spec"
)

type lossReport struct {
	DomainNodes []string      `json:"domainNodes,omitempty"`
	Unlabeled   []string      `json:"unlabeled,omitempty"`
	Voters      int           `json:"voters"`
	ReadyVoters int           `json:"readyVoters"`
	Quorum      int           `json:"quorum"`
	Unplaced    int           `json:"unplaced"`
	Services    []serviceLoss `json:"services"`
	Spare       *ctrl.Spare   `json:"spare,omitempty"`
}

type serviceLoss struct {
	Name         string   `json:"name"`
	Lost         int      `json:"lost"`
	Ready        int      `json:"ready"`
	MinAvailable int      `json:"minAvailable,omitempty"`
	Every        bool     `json:"every,omitempty"`
	Volumes      []string `json:"volumes,omitempty"`
	Placed       []string `json:"placed,omitempty"`
	Unplaced     int      `json:"unplaced"`
	Reason       string   `json:"reason,omitempty"`
}

func simulate(c *api.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Nodes       []string
			Domain      *string
			WorstDomain *string
		}
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF || (req.Domain == nil && req.WorstDomain == nil && len(req.Nodes) == 0) {
			http.Error(w, "select nodes or a failure domain", http.StatusBadRequest)
			return
		}
		if req.WorstDomain != nil && (req.Domain != nil || req.Nodes != nil || !spec.ValidLabelKey(*req.WorstDomain)) {
			http.Error(w, "select one label key instead of nodes or a domain value", http.StatusBadRequest)
			return
		}
		var key, value string
		if req.Domain != nil {
			key, value, _ = strings.Cut(*req.Domain, "=")
			if req.Nodes != nil || !spec.ValidLabelKey(key) || value == "" {
				http.Error(w, "select one LABEL=VALUE instead of nodes", http.StatusBadRequest)
				return
			}
		}
		lost := make(map[string]bool, len(req.Nodes))
		for _, name := range req.Nodes {
			if spec.ValidName(name, 63) != nil || lost[name] {
				http.Error(w, "invalid or repeated node", http.StatusBadRequest)
				return
			}
			lost[name] = true
		}

		ctx := r.Context()
		var v ctrl.View
		if err := simulationList(ctx, c, spec.KindNode, &v.Nodes); err != nil {
			respond(w, nil, err)
			return
		}
		for name := range lost {
			if v.Nodes[name] == nil {
				http.Error(w, "unknown node; reopen the simulator after refresh", http.StatusBadRequest)
				return
			}
		}
		// Resolve the selection from the same inventory used for quorum and
		// placement, not the one the browser saw when it opened the dialog.
		var unlabeled []string
		if req.Domain != nil {
			for name, n := range v.Nodes {
				switch ctrl.NodeLabels(n)[key] {
				case value:
					lost[name] = true
					req.Nodes = append(req.Nodes, name)
				case "":
					unlabeled = append(unlabeled, name)
				}
			}
			if len(req.Nodes) == 0 {
				http.Error(w, "no nodes in that domain; reopen the simulator after refresh", http.StatusBadRequest)
				return
			}
			slices.Sort(req.Nodes)
			slices.Sort(unlabeled)
		}
		var status struct {
			Peers    []string
			CaughtUp *bool `json:"caught_up"`
		}
		err := c.DoWithin(ctx, 5*time.Second, "GET", "/v1/status", nil, &status)
		if err != nil || len(status.Peers) == 0 || status.CaughtUp != nil && !*status.CaughtUp ||
			req.WorstDomain != nil && status.CaughtUp == nil {
			http.Error(w, "Raft voters unavailable", http.StatusBadGateway)
			return
		}
		voters, err := remainingVoters(status.Peers, v.Nodes, lost)
		if err != nil {
			respond(w, nil, err)
			return
		}
		if err := simulationList(ctx, c, spec.KindService, &v.Services); err != nil {
			respond(w, nil, err)
			return
		}
		if err := simulationList(ctx, c, spec.KindInstance, &v.Instances); err != nil {
			respond(w, nil, err)
			return
		}
		quorum := len(status.Peers)/2 + 1
		if req.WorstDomain != nil {
			// Include maintenance exposure, as in doctor. A worst case for
			// one Service need not be the worst case for another or Raft.
			if err := simulationList(ctx, c, spec.KindJob, &v.Jobs); err != nil {
				respond(w, nil, err)
				return
			}
			v.Now = time.Now()
			respond(w, v.DomainLoss(*req.WorstDomain, voters, quorum), nil)
			return
		}
		out := lossReport{
			Voters: len(status.Peers), ReadyVoters: len(voters), Quorum: quorum,
			Services: []serviceLoss{},
		}
		if req.Domain != nil {
			out.DomainNodes, out.Unlabeled = req.Nodes, unlabeled
		}
		v.Now = time.Now()
		losses, spare := ctrl.SimulateRecovery(&v, req.Nodes)
		if out.ReadyVoters >= out.Quorum && status.CaughtUp != nil {
			out.Spare = spare
		}
		for _, l := range losses {
			s := v.Services[l.Name].Spec
			out.Unplaced += l.Unplaced
			out.Services = append(out.Services, serviceLoss{
				Name: l.Name, Lost: l.Lost, Ready: l.Ready, MinAvailable: s.MinAvailable, Every: s.Every,
				Volumes: l.Volumes, Placed: l.Placed, Unplaced: l.Unplaced, Reason: l.Reason,
			})
		}
		respond(w, out, nil)
	}
}

// Missing and offline peers still count toward the majority required.
// Learners aren't peers. A supervisor heartbeat alone can't cast a vote.
func remainingVoters(peers []string, nodes map[string]*spec.Node, lost map[string]bool) ([]string, error) {
	matched := make(map[string]bool, len(peers))
	for _, addr := range peers {
		if _, ok := matched[addr]; ok || addr == "" {
			return nil, errors.New("invalid Raft voters")
		}
		matched[addr] = false
	}
	var ready []string
	for name, node := range nodes {
		s := node.Status
		seen, voter := matched[s.Address]
		if !s.Ready || s.Version == "supervisor-only" || !voter {
			continue
		}
		if seen {
			return nil, errors.New("multiple ready nodes for one voter")
		}
		matched[s.Address] = true
		if !lost[name] {
			ready = append(ready, name)
		}
	}
	return ready, nil
}

// Only return errors about the read, never upstream bodies or workload specs.
func simulationList[S, T any](ctx context.Context, c *api.Client, kind string, dst *map[string]*spec.Typed[S, T]) error {
	var list []*spec.Typed[S, T]
	if err := c.DoWithin(ctx, 5*time.Second, "GET", "/v1/objects/"+kind, nil, &list); err != nil || list == nil {
		return fmt.Errorf("%s list unavailable", kind)
	}
	byName := make(map[string]*spec.Typed[S, T], len(list))
	for _, o := range list {
		if o == nil || o.Kind != kind || o.Name == "" || byName[o.Name] != nil {
			return fmt.Errorf("invalid %s list", kind)
		}
		byName[o.Name] = o
	}
	*dst = byName
	return nil
}
