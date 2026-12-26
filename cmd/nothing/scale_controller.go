package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/zoctl/nothing/internal/agent"
	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func runAutoscalers(ctx context.Context, c *api.Client, pins []agent.Autoscaler, ready func() uint64, logf func(string, ...any)) {
	if _, err := httpsRequests(ctx, c, http.MethodPost, "/v1/apply-checked"); err != nil || len(c.Addrs) != 1 || c.Token == "" {
		logf("autoscale: invalid server credentials or HTTPS address")
		return
	}
	watchTerms(ctx, ready, pins, func(ctx context.Context, term uint64, pin agent.Autoscaler) {
		current := func() bool { return ctx.Err() == nil && ready() == term }
		tr := scaleTransport{c.HTTP.Transport, current, pin.Apply}
		client := &api.Client{Token: c.Token, Addrs: c.Addrs, HTTP: &http.Client{
			Transport: tr, Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}}
		l := scaleLoop{pin: &pin, uid: pin.UID, stable: 2 * time.Minute, interval: 30 * time.Second}
		for current() {
			l.decision = "waiting for stable replicas"
			pass, cancel := context.WithTimeout(ctx, 30*time.Second)
			err := l.once(pass, io.Discard, client, pin.Name)
			cancel()
			if !current() {
				return
			}
			if err != nil {
				l.low = lowDemand{}
				l.decision = "failed; rechecking before next decision"
			}
			logf("autoscale Service/%s uid=%d %s", pin.Name, pin.UID, l.decision)
			select {
			case <-ctx.Done():
				return
			case <-time.After(l.interval):
			}
		}
	})
}

type scaleTransport struct {
	base     http.RoundTripper
	current  func() bool
	approved bool
}

func (t scaleTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return controllerRequest(t.base, r, t.current(), t.approved, "autoscale")
}

// Derive each decision from the same Service revision as the checked write.
func (l *scaleLoop) loadPolicy(s *spec.Service) error {
	a := s.Spec.Autoscale
	pin := l.pin
	if s.UID != pin.UID || s.Name != pin.Name || a == nil || a.Max > pin.Max || s.Owner != "" || s.Set != "" || s.Labels["gitset"] != "" || s.GitCommit != "" || s.GitHold || !s.PreviewUntil.IsZero() {
		return errors.New("not an eligible pinned Service")
	}
	if err := a.Validate(&s.Spec); err != nil {
		return err
	}
	p := scalePolicy{floor: a.Min, ceiling: a.Max, growth: max(1, a.MaxGrowth), target: a.CPU, downDelay: a.ScaleDownDelay.D()}
	for _, f := range a.Schedules {
		when, err := spec.ParseCron(f.Cron)
		if err != nil {
			return err
		}
		p.schedules = append(p.schedules, scaleFloor{f.Min, when})
	}
	if len(a.Metrics) > 0 {
		if pin.MetricsFile == "" {
			return errors.New("missing autoscaler metricsFile")
		}
		p.metricsFile = pin.MetricsFile
	}
	for _, m := range a.Metrics {
		p.metrics = append(p.metrics, scaleMetric{m.Name, max(m.PerReplica, m.Threshold), m.PerReplica > 0})
	}
	l.policy = p
	l.sample = 0
	if p.target > 0 {
		l.sample = 5 * time.Second
	}
	l.apply = pin.Apply && a.Mode == "apply"
	l.window = a.ScaleDownWindow.D()
	return nil
}
