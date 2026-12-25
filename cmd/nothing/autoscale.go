package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"reflect"
	"strconv"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func autoscale(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("autoscale", flag.ContinueOnError)
	floor := fs.Int("min", 1, "minimum replicas")
	ceiling := fs.Int("max", 0, "maximum replicas (required)")
	target := fs.Int("target", 70, "target percent of reserved CPU")
	sample := fs.Duration("sample", 5*time.Second, "time between CPU readings")
	stable := fs.Duration("stabilize", 2*time.Minute, "minimum time unchanged and ready")
	apply := fs.Bool("apply", false, "apply the proposed change")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 || *floor < 1 || *ceiling < *floor || *target < 1 || *target > 100 ||
		*sample < time.Second || *stable <= 0 {
		return errors.New("usage: nothing autoscale [--min 1] --max N [--target 70] [--sample 5s] [--stabilize 2m] [--apply] SERVICE (1 <= min <= max, target 1-100, sample >= 1s, stabilize > 0)")
	}
	name := fs.Arg(0)
	if err := spec.ValidName(name, 50); err != nil {
		return err
	}
	path := "/v1/objects/Service/" + name
	var cur spec.Object
	if _, err := c.Get(ctx, path, &cur); err != nil {
		return err
	}
	s, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](&cur)
	if err != nil {
		return err
	}
	n := s.Spec.ReplicaCount()
	if s.Kind != spec.KindService || s.Name != name || s.UID == 0 || s.Version < s.UID || s.Generation == 0 ||
		s.Updated.IsZero() || s.Spec.Every || n < *floor || n > *ceiling {
		return errors.New("autoscale needs a fixed Service with a replica count within min and max")
	}
	if s.Spec.Resources == nil || s.Spec.Resources.CPU <= 0 {
		return fmt.Errorf("%s needs a positive resources.cpu reservation", s.Ref())
	}
	guard := s.Status.Guard
	if !spec.RolloutReady(s) || s.Status.Moving != "" || (guard.Generation == s.Generation && guard.Result != "ready") {
		fmt.Fprintf(out, "%s unchanged: rollout not ready\n", s.Ref())
		return nil
	}
	if time.Since(s.Updated) < *stable {
		fmt.Fprintf(out, "%s unchanged: stabilizing for %s after last update\n", s.Ref(), *stable)
		return nil
	}

	members := make(map[string]server.Match)
	util, err := scaleUtilization(ctx, c, s, &cur, *sample, *stable, members)
	if err != nil {
		return err
	}
	// Leave a dead band around the target. Removing one copy must also
	// leave enough reserved CPU to carry the load at the target.
	next := n
	goal := float64(*target)
	switch {
	case n < *ceiling && util > goal*1.1:
		next++
	case n > max(*floor, s.Spec.MinAvailable) && util < goal*0.9 && util*float64(n) <= goal*float64(n-1):
		next--
	}
	fmt.Fprintf(out, "%s generation %d CPU %.1f%% (target %d%%) replicas %d -> %d", s.Ref(), s.Generation, util, *target, n, next)
	if next == n {
		fmt.Fprintln(out, " (unchanged)")
		return nil
	}
	if !*apply {
		fmt.Fprintln(out, " (dry run)")
		return nil
	}
	fmt.Fprintln(out)
	if err := ctx.Err(); err != nil {
		return err
	}
	// Preserve fields this CLI may not know about. Only submit user fields.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(cur.Spec, &fields); err != nil {
		return err
	}
	fields["replicas"] = json.RawMessage(strconv.Itoa(next))
	body, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	obj := &spec.Object{Meta: spec.Meta{Kind: s.Kind, Name: name, Labels: s.Labels}, Spec: body}
	req := newCheckedApply([]*spec.Object{obj})
	req.match(cur.Meta)
	req.Members = members
	_, err = req.send(ctx, c, false)
	return err
}

func scaleUtilization(ctx context.Context, c *api.Client, s *spec.Service, cur *spec.Object, sample, stable time.Duration, expected map[string]server.Match) (float64, error) {
	members, err := scaleMembers(ctx, c, s, stable)
	if err != nil {
		return 0, err
	}
	first, err := scaleCounters(ctx, c, members)
	if err != nil {
		return 0, err
	}
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-time.After(sample):
	}
	last, err := scaleCounters(ctx, c, members)
	if err != nil {
		return 0, err
	}
	// Bracket the counters with membership and Service reads. A replacement
	// can have the same name, and labels don't advance the generation.
	after, err := scaleMembers(ctx, c, s, stable)
	if err != nil {
		return 0, err
	}
	if !maps.Equal(members, after) {
		return 0, fmt.Errorf("%s instances changed during sampling", s.Ref())
	}
	var now spec.Object
	if _, err := c.Get(ctx, "/v1/objects/"+s.Ref(), &now); err != nil {
		return 0, err
	}
	if !reflect.DeepEqual(*cur, now) {
		return 0, fmt.Errorf("%s changed during sampling", s.Ref())
	}
	var cores float64
	for name, a := range first {
		b := last[name]
		dt := b.at.Sub(a.at)
		if time.Since(b.at) > scaleFresh || dt < sample/2 || dt-sample > scaleFresh || b.id != a.id || b.usec < a.usec {
			return 0, fmt.Errorf("%s: stale CPU readings, cgroup changed or counter reset", name)
		}
		cores += float64(b.usec-a.usec) / 1e6 / dt.Seconds()
	}
	reserved := float64(s.Spec.Resources.CPU) * float64(len(members)) / 1000
	util := 100 * cores / reserved
	if math.IsInf(util, 0) || math.IsNaN(util) {
		return 0, errors.New("invalid CPU utilization")
	}
	for name, m := range members {
		expected[name] = server.Match{UID: m.uid, Version: m.version}
	}
	return util, nil
}

type scaleMember struct {
	node         string
	uid, version uint64
	restarts     int
	ready        time.Time
}

func scaleMembers(ctx context.Context, c *api.Client, s *spec.Service, stable time.Duration) (map[string]scaleMember, error) {
	var instances []spec.Instance
	if _, err := c.Get(ctx, "/v1/objects/Instance", &instances); err != nil {
		return nil, err
	}
	members := make(map[string]scaleMember)
	for i := range instances {
		in := &instances[i]
		if in.Owner != s.Ref() || in.Status.Terminal() {
			continue
		}
		if in.Kind != spec.KindInstance || in.Name == "" || in.UID == 0 || in.Version < in.UID || in.Spec.Node == "" ||
			in.Spec.Desired != spec.DesiredRun || in.Status.Phase != spec.PhaseRunning ||
			!in.Status.Ready || in.Status.ReadySince.IsZero() || time.Since(in.Status.ReadySince) < stable {
			return nil, fmt.Errorf("%s: instance %s not stably ready", s.Ref(), in.Name)
		}
		// As in the controller, a replica-only change keeps older copies.
		if in.Spec.Generation == 0 || in.Spec.Generation > s.Generation ||
			(in.Spec.Generation < s.Generation && !reflect.DeepEqual(in.Spec.Template, s.Spec.Template)) {
			return nil, fmt.Errorf("%s: instance %s has an old template", s.Ref(), in.Name)
		}
		if _, dup := members[in.Name]; dup {
			return nil, fmt.Errorf("duplicate instance %s", in.Name)
		}
		members[in.Name] = scaleMember{in.Spec.Node, in.UID, in.Version, in.Status.Restarts, in.Status.ReadySince}
	}
	if len(members) != s.Spec.ReplicaCount() {
		return nil, fmt.Errorf("%s: expected %d live instances, got %d", s.Ref(), s.Spec.ReplicaCount(), len(members))
	}
	return members, nil
}

const scaleFresh = 10 * time.Second

type scaleCounter struct {
	at   time.Time
	id   string
	usec uint64
}

func scaleCounters(ctx context.Context, c *api.Client, members map[string]scaleMember) (map[string]scaleCounter, error) {
	// The process sum shown by top loses the CPU of workers that exit.
	// Old agents and servers that only return that sum can't be used.
	var nodes []server.TopNode
	start := time.Now()
	if _, err := c.Get(ctx, "/v1/top", &nodes); err != nil {
		return nil, err
	}
	now := time.Now()
	counters := make(map[string]scaleCounter)
	seen := make(map[string]bool)
	for _, node := range nodes {
		u := node.Usage
		if u == nil || node.Error != "" {
			continue
		}
		for _, in := range u.Instances {
			m, ok := members[in.Name]
			if !ok {
				continue
			}
			cpu := in.CgroupCPU
			if _, dup := counters[in.Name]; dup || node.Node != m.node || in.UID != m.uid || in.Procs <= 0 ||
				cpu == nil || cpu.ID == "" || seen[cpu.ID] || cpu.UsageUsec == nil || *cpu.UsageUsec == 0 {
				return nil, fmt.Errorf("%s: missing or invalid cgroup CPU sample", in.Name)
			}
			if u.Time.Before(start.Add(-time.Second)) || now.Sub(u.Time) > scaleFresh || cpu.Time.Before(u.Time) || cpu.Time.After(now.Add(time.Second)) {
				return nil, fmt.Errorf("%s: stale CPU sample or clock skew", in.Name)
			}
			seen[cpu.ID] = true
			counters[in.Name] = scaleCounter{cpu.Time, cpu.ID, *cpu.UsageUsec}
		}
	}
	if len(counters) != len(members) {
		return nil, fmt.Errorf("incomplete CPU samples: got %d of %d", len(counters), len(members))
	}
	return counters, nil
}
