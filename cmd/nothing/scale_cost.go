package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/ctrl"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func previewPoolCost(ctx context.Context, out io.Writer, c *api.Client, s *spec.Service, members map[string]server.Match, next int) error {
	const cmd = "autoscale --pool-cost"
	var status struct {
		CaughtUp bool `json:"caught_up"`
	}
	if _, err := c.Get(ctx, "/v1/status", &status); err != nil {
		return diagnostic.ReadError(cmd, "Raft status", err)
	}
	if !status.CaughtUp {
		return errors.New("server has not caught up")
	}
	var v ctrl.View
	var err error
	v.Nodes, err = diagnostic.List[spec.NodeSpec, spec.NodeStatus](ctx, c, spec.KindNode)
	if err != nil {
		return diagnostic.ReadError(cmd, "nodes", err)
	}
	v.Pools, err = diagnostic.List[spec.PoolSpec, spec.PoolStatus](ctx, c, spec.KindPool)
	if err != nil {
		return diagnostic.ReadError(cmd, "pools", err)
	}
	v.Jobs, err = diagnostic.List[spec.JobSpec, spec.JobStatus](ctx, c, spec.KindJob)
	if err != nil {
		return diagnostic.ReadError(cmd, "jobs", err)
	}
	v.Instances, err = diagnostic.List[spec.InstanceSpec, spec.InstanceStatus](ctx, c, spec.KindInstance)
	if err != nil {
		return diagnostic.ReadError(cmd, "instances", err)
	}
	v.Services, err = diagnostic.List[spec.ServiceSpec, spec.ServiceStatus](ctx, c, spec.KindService)
	if err != nil {
		return diagnostic.ReadError(cmd, "services", err)
	}
	// Don't price a different rollout from the one whose CPU we sampled.
	if cur := v.Services[s.Name]; cur == nil || cur.UID != s.UID || cur.Version != s.Version {
		return errors.New("Service changed before Pool preview")
	}
	for name, m := range members {
		if in := v.Instances[name]; in == nil || in.Owner != s.Ref() || in.UID != m.UID || in.Version != m.Version {
			return errors.New("instances changed before Pool preview")
		}
	}
	v.Now = time.Now()
	growth, err := v.PreviewGrowth(s.Name, next)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Additional replicas: %d fit now, %d covered by Pools, %d still waiting\n", growth.Placed, growth.Covered, growth.Waiting)
	for _, name := range slices.Sorted(maps.Keys(v.Pools)) {
		p := v.Pools[name]
		before, after := growth.Baseline[name], growth.Projected[name]
		fmt.Fprintf(out, "%s desired now %d, next pass without/with growth %d/%d", p.Ref(), p.Status.Desired, before, after)
		if b := p.Spec.HourlyBudget; b != nil {
			// A Pool already above a lowered budget can have arbitrarily large desired counts.
			cost := func(n int) *big.Int {
				return new(big.Int).Mul(big.NewInt(int64(n)), big.NewInt(int64(b.MachineMilliUSD)))
			}
			fmt.Fprintf(out, ", estimate %s/%s milliUSD/h (budget %d)\n", cost(before), cost(after), b.LimitMilliUSD)
		} else {
			fmt.Fprintln(out, ", cost unknown")
		}
	}
	return nil
}
