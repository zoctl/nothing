package main

import (
	"bufio"
	"bytes"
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
	Created        time.Time     `json:"created,omitzero"`
	Replicas       int           `json:"replicas"`
	Interval       string        `json:"interval"`
	Windows        int           `json:"windows"`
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
	history := fs.String("history", "", "size from saved JSON windows instead of sampling")
	format := fs.String("o", "", "json includes the sampled history")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var replay, sampling bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "history":
			replay = true
		case "interval", "count":
			sampling = true
		}
	})
	name := fs.Arg(0)
	if replay && (sampling || *history == "") || fs.NArg() != 1 || spec.ValidName(name, 50) != nil ||
		*interval < 5*time.Second || *interval > 5*time.Minute ||
		*count < 20 || *count > 1440 || (*format != "" && *format != "json") {
		return errors.New("usage: nothing recommend [[-interval 5s..5m] [-count 20..1440] | -history FILE] [-o json] SERVICE")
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
	r := sizingReport{Service: name, UID: s.UID, Created: s.Created.UTC(), Generation: s.Generation, Replicas: s.Spec.ReplicaCount()}
	if replay {
		err = r.replay(ctx, *history, s.Spec.Resources)
	} else {
		r.Interval, r.Windows = interval.String(), 1
		err = r.sample(ctx, c, s, &cur, stable, *interval, *count)
	}
	if err != nil {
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

// Replay only original, disjoint windows. No counter deltas cross a gap,
// and a short window has no more weight than its number of intervals.
func (r *sizingReport) replay(ctx context.Context, path string, res *spec.Resources) error {
	data, err := readSnapshotInput(path, 16<<20, 0o022)
	if err != nil {
		return errors.New("sizing history requires a nonempty regular file up to 16 MiB, not writable by group or others")
	}
	scan := bufio.NewScanner(bytes.NewReader(data))
	scan.Buffer(nil, 256<<10)
	now := time.Now()
	for scan.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.addWindow(scan.Bytes(), now); err != nil {
			return fmt.Errorf("sizing history line %d: %w", r.Windows+1, err)
		}
	}
	if scan.Err() != nil {
		return errors.New("sizing history record too large")
	}
	if err := r.summarize(res); err != nil {
		return err
	}
	r.Notes = append(r.Notes, fmt.Sprintf("Saved history: %d windows at %s, %s to %s. Gaps excluded.",
		r.Windows, r.Interval, r.History[0].At.Format(time.RFC3339), r.History[len(r.History)-1].At.Format(time.RFC3339)))
	return nil
}

func (r *sizingReport) addWindow(line []byte, now time.Time) error {
	var w sizingReport
	invalid := errors.New("expected one original recommend -o json window")
	if json.Unmarshal(line, &w) != nil || w.Windows != 1 || len(w.History) < 21 || len(w.History) > 1441 {
		return invalid
	}
	canonical, err := json.Marshal(w)
	if err != nil || !bytes.Equal(canonical, line) {
		return invalid
	}
	if w.Service != r.Service || w.UID != r.UID || w.Generation != r.Generation || w.Replicas != r.Replicas ||
		r.Created.IsZero() || !w.Created.Equal(r.Created) {
		return errors.New("saved window doesn't match the live Service and generation")
	}
	interval, err := time.ParseDuration(w.Interval)
	if err != nil || interval < 5*time.Second || interval > 5*time.Minute || r.Windows != 0 && w.Interval != r.Interval {
		return errors.New("expected a common sampling interval of 5s to 5m")
	}
	first := w.History[0].At
	if first.Before(r.Created) || now.Sub(first) > 30*24*time.Hour || w.History[len(w.History)-1].At.After(now) {
		return errors.New("window outside the last 30 days or before Service creation")
	}
	if n := len(r.History); n > 0 && !first.After(r.History[n-1].At) {
		return errors.New("overlapping or out-of-order windows")
	}
	for i, p := range w.History {
		if p.At.Location() != time.UTC || p.Memory == 0 || (i == 0 && p.CPU != nil) || (i > 0 && p.CPU == nil) {
			return invalid
		}
		if i > 0 {
			dt := p.At.Sub(w.History[i-1].At)
			// The saved UTC times don't have Go's monotonic component.
			if *p.CPU < 0 || dt < interval-interval/100 || dt > interval+scaleFresh {
				return invalid
			}
		}
	}
	r.Windows++
	r.Interval = w.Interval
	r.History = append(r.History, w.History...)
	return nil
}

func (r *sizingReport) print(w io.Writer) error {
	out := bufio.NewWriter(w)
	count := len(r.History) - r.Windows
	var elapsed time.Duration
	for i, p := range r.History {
		if p.CPU != nil {
			elapsed += p.At.Sub(r.History[i-1].At)
		}
	}
	elapsed = elapsed.Round(time.Second)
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
