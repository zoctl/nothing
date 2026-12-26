package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

// Keep just the highest reading across replicas for each resource. The
// busiest replica can change, and a mean can hide one hot shard throughout.
type sizingPoint struct {
	At     time.Time `json:"at"`
	CPU    *float64  `json:"millicores,omitempty"` // no interval before the baseline
	Memory uint64    `json:"memoryBytes"`
}

type sizingReport struct {
	Service        string        `json:"service"`
	UID            uint64        `json:"uid"`
	Generation     uint64        `json:"generation"`
	Replicas       int           `json:"replicas"`
	ReservedCPU    int           `json:"reservedMillicores"`
	ReservedMemory int           `json:"reservedMiB"`
	P95            float64       `json:"p95Millicores"`
	Peak           uint64        `json:"peakMemoryBytes"`
	CPU            int           `json:"suggestedMillicores,omitempty"`
	Memory         int           `json:"suggestedMiB,omitempty"`
	Notes          []string      `json:"notes"`
	History        []sizingPoint `json:"history"`
}

func recommend(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("recommend", flag.ContinueOnError)
	interval := fs.Duration("interval", 30*time.Second, "delay between readings (5s to 5m)")
	count := fs.Int("count", 20, "number of intervals (20 to 1440)")
	format := fs.String("o", "", "json includes the sampled history")
	if err := fs.Parse(args); err != nil {
		return err
	}
	name := fs.Arg(0)
	if fs.NArg() != 1 || spec.ValidName(name, 50) != nil || *interval < 5*time.Second || *interval > 5*time.Minute ||
		*count < 20 || *count > 1440 || (*format != "" && *format != "json") {
		return errors.New("usage: nothing recommend [-interval 5s..5m] [-count 20..1440] [-o json] SERVICE")
	}
	var cur spec.Object
	if _, err := c.Get(ctx, "/v1/objects/Service/"+name, &cur); err != nil {
		return err
	}
	s, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](&cur)
	if err != nil {
		return err
	}
	const stable = 2 * time.Minute
	guard := s.Status.Guard
	if s.Kind != spec.KindService || s.Name != name || s.UID == 0 || s.Version < s.UID || s.Generation == 0 ||
		s.Updated.IsZero() || time.Since(s.Updated) < stable || !spec.RolloutReady(s) || s.Status.Moving != "" ||
		(guard.Generation == s.Generation && guard.Result != "ready") {
		return errors.New("recommend needs a ready, fixed-replica Service unchanged for at least 2m")
	}
	r := sizingReport{Service: name, UID: s.UID, Generation: s.Generation, Replicas: s.Spec.ReplicaCount()}
	if err := r.sample(ctx, c, s, &cur, stable, *interval, *count); err != nil {
		return err
	}
	if *format == "json" {
		return json.NewEncoder(out).Encode(r)
	}
	return r.print(out)
}

func (r *sizingReport) sample(ctx context.Context, c *api.Client, s *spec.Service, cur *spec.Object, stable, interval time.Duration, count int) error {
	members, err := scaleMembers(ctx, c, s, stable)
	if err != nil {
		return err
	}
	var prev map[string]scaleCounter
	for i := 0; i <= count; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(interval):
			}
		}
		next, err := scaleCounters(ctx, c, members)
		if err != nil {
			return err
		}
		point := sizingPoint{At: time.Now().UTC()}
		if i == count {
			if err := recheckScaleMembers(ctx, c, s, cur, stable, members); err != nil {
				return err
			}
		}
		var high float64
		for key, b := range next {
			if b.memory == nil || *b.memory == 0 {
				return fmt.Errorf("%s: missing or zero cgroup memory.current", key)
			}
			point.Memory = max(point.Memory, *b.memory)
			if prev != nil {
				cores, err := b.coresSince(key, prev[key], interval)
				if err != nil {
					return err
				}
				high = max(high, cores*1000)
			}
		}
		if prev != nil {
			point.CPU = &high
		}
		r.History = append(r.History, point)
		prev = next
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return r.summarize(s.Spec.Resources)
}

func (r *sizingReport) print(w io.Writer) error {
	out := bufio.NewWriter(w)
	count := len(r.History) - 1
	elapsed := r.History[count].At.Sub(r.History[0].At).Round(time.Second)
	fmt.Fprintf(out, "Service/%s generation %d, %d replicas, %d intervals over %s (read only)\n",
		r.Service, r.Generation, r.Replicas, count, elapsed)
	fmt.Fprintf(out, "Per replica: reserved %dm CPU, %d MiB memory; observed p95 %.1fm CPU, peak %.1f MiB memory\n",
		r.ReservedCPU, r.ReservedMemory, r.P95, float64(r.Peak)/(1<<20))
	if r.CPU > 0 {
		fmt.Fprintf(out, "Suggested CPU reservation: %dm\n", r.CPU)
	}
	if r.Memory > 0 {
		fmt.Fprintf(out, "Suggested memory reservation: %d MiB\n", r.Memory)
	}
	for _, note := range r.Notes {
		fmt.Fprintln(out, note)
	}
	return out.Flush()
}

func (r *sizingReport) summarize(res *spec.Resources) error {
	var cpu []float64
	for _, p := range r.History {
		r.Peak = max(r.Peak, p.Memory)
		if p.CPU != nil {
			cpu = append(cpu, *p.CPU)
		}
	}
	if len(cpu) < 20 || r.Peak == 0 {
		return errors.New("incomplete sizing history")
	}
	slices.Sort(cpu)
	r.P95 = cpu[len(cpu)-1-len(cpu)/20] // nearest rank
	if 1.25*cpu[len(cpu)-1] > math.MaxInt32 || 1.25*float64(r.Peak)/(1<<20) > math.MaxInt32 {
		return errors.New("sample outside supported reservation range")
	}
	var limit spec.Limit
	if res != nil {
		r.ReservedCPU, r.ReservedMemory = res.CPU, res.Memory
		if res.Limit != nil {
			limit = *res.Limit
		}
	}
	r.Notes = append(r.Notes, "Estimates include 25% headroom. Check peak traffic and throttling before changing reservations.")
	cpuTarget := max(10, int(math.Ceil(1.25*r.P95)))
	memoryTarget := int(math.Ceil(1.25 * float64(r.Peak) / (1 << 20)))
	switch {
	case r.P95 == 0:
		r.Notes = append(r.Notes, "No CPU suggestion: p95 was idle.")
	case limit.CPU > 0 && cpuTarget > limit.CPU:
		r.Notes = append(r.Notes, "Review resources.limit.cpu: the estimate exceeds it.")
	default:
		r.CPU = cpuTarget
		if r.ReservedCPU == 0 && cpuTarget < 1000 {
			r.Notes = append(r.Notes, "This would reduce the default CPU share on a busy node. Check contention first.")
		}
	}
	switch {
	case limit.Memory > 0 && memoryTarget > limit.Memory:
		r.Notes = append(r.Notes, "Review resources.limit.memory: the estimate exceeds it.")
	case limit.Memory == 0 && (r.ReservedMemory == 0 || memoryTarget < r.ReservedMemory):
		r.Notes = append(r.Notes, "No memory suggestion: this would introduce or lower a hard cap. Review resources.limit.memory first.")
	default:
		r.Memory = memoryTarget
	}
	return nil
}
