package main

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

type scalePolicy struct {
	floor, ceiling, target, growth int
	downDelay                      time.Duration
	schedules                      []scaleFloor
	metricsFile                    string
	metrics                        []scaleMetric
}

type scaleFloor struct {
	count int
	when  *spec.Cron
}

type scaleMetric struct {
	name       string
	target     float64
	perReplica bool
}

func (p *scalePolicy) flags(fs *flag.FlagSet) {
	fs.IntVar(&p.floor, "min", 1, "minimum replicas")
	fs.IntVar(&p.ceiling, "max", 0, "maximum replicas (required)")
	fs.IntVar(&p.target, "target", 70, "target percent of reserved CPU")
	fs.IntVar(&p.growth, "max-growth", 1, "most replicas to add per decision")
	fs.DurationVar(&p.downDelay, "scale-down-delay", 0, "minimum time unchanged and ready before removing a replica")
	fs.Func("scheduled-min", "N=CRON minimum during matching UTC minutes (repeatable)", func(arg string) error {
		count, expr, _ := strings.Cut(arg, "=")
		n, err := strconv.Atoi(count)
		if err != nil || n < 1 {
			return errors.New("want N=CRON with N positive")
		}
		when, err := spec.ParseCron(expr)
		if err != nil {
			return err
		}
		p.schedules = append(p.schedules, scaleFloor{n, when})
		return nil
	})
	fs.StringVar(&p.metricsFile, "metrics", "", "local file of additional readings")
	fs.Func("per-replica", "NAME=TARGET for a total divided among replicas (repeatable)", func(arg string) error { return p.addMetric(arg, true) })
	fs.Func("threshold", "NAME=TARGET for a gauge such as latency (repeatable)", func(arg string) error { return p.addMetric(arg, false) })
}

func (p *scalePolicy) addMetric(arg string, perReplica bool) error {
	name, raw, _ := strings.Cut(arg, "=")
	target, ok := metricNumber(raw)
	if spec.ValidName(name, 63) != nil || !ok || target == 0 {
		return errors.New("want NAME=TARGET with a positive target")
	}
	for _, m := range p.metrics {
		if m.name == name {
			return fmt.Errorf("duplicate metric %s", name)
		}
	}
	p.metrics = append(p.metrics, scaleMetric{name, target, perReplica})
	return nil
}

func (p *scalePolicy) validate() error {
	if p.floor < 1 || p.ceiling < p.floor || p.target < 1 || p.target > 100 || p.growth < 1 || p.downDelay < 0 {
		return errors.New("autoscale needs 1 <= min <= max, target 1-100, max-growth >= 1 and scale-down-delay >= 0")
	}
	for _, f := range p.schedules {
		if f.count < p.floor || f.count > p.ceiling {
			return errors.New("scheduled-min must be between min and max")
		}
	}
	if (p.metricsFile != "") != (len(p.metrics) > 0) {
		return errors.New("use --metrics with --per-replica or --threshold")
	}
	return nil
}

// Take the largest recommendation. One busy signal can grow the Service,
// but every signal must agree before we remove a replica.
func (p *scalePolicy) decide(n, minAvailable int, obs scaleObservation, now time.Time) (int, string, error) {
	var detail strings.Builder
	floor := max(p.floor, minAvailable)
	if len(p.schedules) > 0 {
		minute := now.UTC().Truncate(time.Minute)
		for _, f := range p.schedules {
			if f.when.Next(minute.Add(-time.Minute)).Equal(minute) {
				floor = max(floor, f.count)
			}
		}
		fmt.Fprintf(&detail, ", minimum %d at %s", floor, minute.Format(time.RFC3339))
	}
	limit := n + min(p.growth, p.ceiling-n)
	next := max(floor, n-1)
	if p.target > 0 {
		next = max(next, scaleTotal(n, limit, obs.cpu*float64(n)/float64(p.target)))
	}
	if len(p.metrics) > 0 && (obs.measured.Before(obs.stableSince) || obs.measured.After(now) || now.Sub(obs.measured) > scaleFresh) {
		return 0, "", errors.New("external metrics stale, in the future or from before the rollout was ready")
	}
	for _, m := range p.metrics {
		value, ok := obs.metrics[m.name]
		if !ok {
			return 0, "", fmt.Errorf("missing metric %s", m.name)
		}
		ratio := value / m.target
		if m.perReplica {
			next = max(next, scaleTotal(n, limit, ratio))
			fmt.Fprintf(&detail, ", %s %g (target %g per replica)", m.name, value, m.target)
		} else {
			// Latency doesn't scale linearly with replica count.
			if ratio > 1.1 && n < limit {
				next = max(next, n+1)
			} else if ratio >= 0.9 {
				next = max(next, n)
			}
			fmt.Fprintf(&detail, ", %s %g (threshold %g)", m.name, value, m.target)
		}
	}
	if next < n && now.Sub(obs.stableSince) < p.downDelay {
		next = n
		fmt.Fprintf(&detail, ", waiting for scale-down delay %s", p.downDelay)
	}
	return min(next, limit), detail.String(), nil
}

// needed is the total load divided by the target per replica. Keep a 10%
// dead band. Remove only one, and only if the rest can carry the load.
func scaleTotal(n, limit int, needed float64) int {
	if needed > 1.1*float64(n) {
		// Clamp before converting: a large reading can overflow an int.
		if needed >= float64(limit) {
			return limit
		}
		return int(math.Ceil(needed))
	}
	if needed < 0.9*float64(n) && needed <= float64(n-1) {
		return n - 1
	}
	return n
}
