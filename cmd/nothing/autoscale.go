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
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/agent"
	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

type scaleLoop struct {
	pin                              *agent.Autoscaler
	decision                         string
	policy                           scalePolicy
	sample, stable, interval, window time.Duration
	apply, poolCost                  bool
	uid                              uint64
	low                              lowDemand
}

type lowDemand struct {
	since, last time.Time
	version     uint64
	members     map[string]server.Match
}

func autoscale(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("autoscale", flag.ContinueOnError)
	var loop scaleLoop
	loop.policy.flags(fs)
	fs.DurationVar(&loop.sample, "sample", 5*time.Second, "time between CPU readings")
	fs.DurationVar(&loop.stable, "stabilize", 2*time.Minute, "minimum time unchanged and ready")
	fs.DurationVar(&loop.interval, "interval", 0, "wait between decisions (10s to 24h)")
	fs.DurationVar(&loop.window, "scale-down-window", 0, "require repeated low demand over this period (needs --interval)")
	fs.BoolVar(&loop.apply, "apply", false, "apply proposed changes")
	fs.BoolVar(&loop.poolCost, "pool-cost", false, "estimate Pool demand and hourly cost for growth (preview only)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 || loop.sample < time.Second || loop.stable <= 0 {
		return errors.New("usage: nothing autoscale [options] --max N [--pool-cost | --apply] SERVICE (sample >= 1s, stabilize > 0)")
	}
	if loop.apply && loop.poolCost {
		return errors.New("autoscale --pool-cost is preview only; omit --apply")
	}
	var badInterval, badWindow bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "interval":
			badInterval = loop.interval < 10*time.Second || loop.interval > 24*time.Hour
		case "scale-down-window":
			badWindow = loop.interval == 0 || loop.window <= 0
		}
	})
	if badInterval {
		return errors.New("autoscale --interval must be from 10s to 24h")
	}
	if badWindow {
		return errors.New("autoscale --scale-down-window needs a positive duration and --interval")
	}
	if err := loop.policy.validate(); err != nil {
		return err
	}
	name := fs.Arg(0)
	if err := spec.ValidName(name, 50); err != nil {
		return err
	}
	if c == nil {
		if loop.interval == 0 {
			c = cli()
		} else {
			var err error
			c, err = bearerClient("autoscale")
			if err != nil {
				return err
			}
		}
		c.HTTP.Timeout = 10 * time.Second
	}
	if loop.interval > 0 {
		if c.Token == "" || strings.TrimSpace(c.Token) != c.Token {
			return errors.New("autoscale --interval needs a bearer token")
		}
		if _, err := c.HTTPSRequests(ctx, http.MethodGet, "/"); err != nil {
			return err
		}
	}
	for {
		if err := loop.once(ctx, out, c, name); err != nil || loop.interval == 0 {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(loop.interval):
		}
	}
}

func (l *scaleLoop) once(ctx context.Context, out io.Writer, c *api.Client, name string) error {
	policy := &l.policy
	path := "/v1/objects/Service/" + name
	var cur spec.Object
	if _, err := c.Get(ctx, path, &cur); err != nil {
		return err
	}
	s, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](&cur)
	if err != nil {
		return err
	}
	if l.pin != nil {
		if err := l.loadPolicy(s); err != nil {
			return err
		}
	} else if l.apply && s.Spec.Autoscale != nil {
		return errors.New("remove spec.autoscale before using CLI --apply")
	}
	n := s.Spec.ReplicaCount()
	if s.Kind != spec.KindService || s.Name != name || s.UID == 0 || s.Version < s.UID || s.Generation == 0 ||
		s.Updated.IsZero() || s.Spec.Every || n < policy.floor || n > policy.ceiling {
		return errors.New("autoscale needs a fixed Service with a replica count within min and max")
	}
	if l.uid != 0 && l.uid != s.UID {
		return fmt.Errorf("%s was replaced; restart autoscale after review", s.Ref())
	}
	l.uid = s.UID
	if policy.target > 0 && (s.Spec.Resources == nil || s.Spec.Resources.CPU <= 0) {
		return fmt.Errorf("%s needs a positive resources.cpu reservation", s.Ref())
	}
	guard := s.Status.Guard
	if !spec.RolloutReady(s) || s.Status.Moving != "" || (guard.Generation == s.Generation && guard.Result != "ready") {
		l.low = lowDemand{}
		fmt.Fprintf(out, "%s unchanged: rollout not ready\n", s.Ref())
		return nil
	}
	if time.Since(s.Updated) < l.stable {
		l.low = lowDemand{}
		fmt.Fprintf(out, "%s unchanged: stabilizing for %s after last update\n", s.Ref(), l.stable)
		return nil
	}

	obs := scaleObservation{stableSince: s.Updated}
	if err := obs.sample(ctx, c, s, &cur, l.sample, l.stable, policy.metricsFile); err != nil {
		return err
	}
	now := time.Now()
	next, detail, err := policy.decide(n, s.Spec.MinAvailable, obs, now)
	if err != nil {
		return err
	}
	if next < n && !l.canShrink(now, s.Version, obs.members) {
		next = n
		detail += fmt.Sprintf(", waiting for low demand over %s", l.window)
	} else {
		l.low = lowDemand{}
	}
	l.decision = fmt.Sprintf("replicas %d -> %d apply=%t", n, next, l.apply)
	fmt.Fprintf(out, "%s generation %d CPU %.1f%% (target %d%%)%s replicas %d -> %d", s.Ref(), s.Generation, obs.cpu, policy.target, detail, n, next)
	if next == n {
		fmt.Fprintln(out, " (unchanged)")
		return nil
	}
	if !l.apply {
		fmt.Fprintln(out, " (dry run)")
		if l.poolCost && next > n {
			return previewPoolCost(ctx, out, c, s, obs.members, next)
		}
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
	req.Members = obs.members
	_, err = req.send(ctx, c, false)
	return err
}

// Don't carry idle time over a replacement, a version change or a missed pass.
func (l *scaleLoop) canShrink(now time.Time, version uint64, members map[string]server.Match) bool {
	if l.window == 0 {
		return true
	}
	low := &l.low
	if low.version != version || !maps.Equal(low.members, members) || now.Sub(low.last)-l.interval-l.sample > scaleFresh {
		*low = lowDemand{since: now, version: version, members: members}
	}
	low.last = now
	return now.Sub(low.since) >= l.window
}

type scaleObservation struct {
	cpu         float64
	members     map[string]server.Match
	stableSince time.Time
	metrics     map[string]float64
	measured    time.Time
}

func (obs *scaleObservation) sample(ctx context.Context, c *api.Client, s *spec.Service, cur *spec.Object, sample, stable time.Duration, metricsFile string) error {
	members, err := scaleMembers(ctx, c, s, stable)
	if err != nil {
		return err
	}
	var first, last map[string]scaleCounter
	if sample > 0 {
		first, err = scaleCounters(ctx, c, members)
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sample):
		}
		last, err = scaleCounters(ctx, c, members)
		if err != nil {
			return err
		}
	}
	if metricsFile != "" {
		if err := obs.readMetrics(metricsFile, s); err != nil {
			return err
		}
	}
	if err := recheckScaleMembers(ctx, c, s, cur, stable, members); err != nil {
		return err
	}
	if sample > 0 {
		var cores float64
		for name, a := range first {
			used, err := last[name].coresSince(name, a, sample)
			if err != nil {
				return err
			}
			cores += used
		}
		reserved := float64(s.Spec.Resources.CPU) * float64(len(members)) / 1000
		util := 100 * cores / reserved
		if math.IsInf(util, 0) || math.IsNaN(util) {
			return errors.New("invalid CPU utilization")
		}
		obs.cpu = util
	}
	obs.members = make(map[string]server.Match, len(members))
	for name, m := range members {
		obs.members[name] = server.Match{UID: m.uid, Version: m.version}
		if m.ready.After(obs.stableSince) {
			obs.stableSince = m.ready
		}
	}
	return nil
}

// Bracket all readings with membership and Service reads. A replacement
// can have the same name, and labels don't advance the generation.
func recheckScaleMembers(ctx context.Context, c *api.Client, s *spec.Service, cur *spec.Object, stable time.Duration, members map[string]scaleMember) error {
	after, err := scaleMembers(ctx, c, s, stable)
	if err != nil {
		return err
	}
	if !maps.Equal(members, after) {
		return fmt.Errorf("%s instances changed during sampling", s.Ref())
	}
	var now spec.Object
	if _, err := c.Get(ctx, "/v1/objects/"+s.Ref(), &now); err != nil {
		return err
	}
	if !reflect.DeepEqual(*cur, now) {
		return fmt.Errorf("%s changed during sampling", s.Ref())
	}
	return nil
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
	at     time.Time
	id     string
	usec   uint64
	memory *uint64
}

func (b scaleCounter) coresSince(name string, a scaleCounter, sample time.Duration) (float64, error) {
	dt := b.at.Sub(a.at)
	if time.Since(b.at) > scaleFresh || dt < sample/2 || dt-sample > scaleFresh || b.id != a.id || b.usec < a.usec {
		return 0, fmt.Errorf("%s: stale CPU readings, cgroup changed or counter reset", name)
	}
	return float64(b.usec-a.usec) / 1e6 / dt.Seconds(), nil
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
			counters[in.Name] = scaleCounter{at: cpu.Time, id: cpu.ID, usec: *cpu.UsageUsec, memory: in.CgroupMemory}
		}
	}
	if len(counters) != len(members) {
		return nil, fmt.Errorf("incomplete CPU samples: got %d of %d", len(counters), len(members))
	}
	return counters, nil
}
