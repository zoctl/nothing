package spec

import (
	"errors"
	"math"
	"time"
)

// Autoscale stores intent with the Service. No local path or credential
// can be selected by a manifest. Preview is the default.
type Autoscale struct {
	Min             int             `json:"min"`
	Max             int             `json:"max"`
	CPU             int             `json:"cpu,omitempty"`
	MaxGrowth       int             `json:"maxGrowth,omitempty"`
	ScaleDownDelay  Duration        `json:"scaleDownDelay,omitempty"`
	ScaleDownWindow Duration        `json:"scaleDownWindow,omitempty"`
	Metrics         []ScaleMetric   `json:"metrics,omitempty"`
	Schedules       []ScaleSchedule `json:"schedules,omitempty"`
	Mode            string          `json:"mode,omitempty"`
}
type ScaleMetric struct {
	Name       string  `json:"name"`
	PerReplica float64 `json:"perReplica,omitempty"`
	Threshold  float64 `json:"threshold,omitempty"`
}
type ScaleSchedule struct {
	Cron string `json:"cron"`
	Min  int    `json:"min"`
}

func (p *Autoscale) Validate(s *ServiceSpec) error {
	if s.Every || s.Stable || s.Offline || len(s.Roles) > 0 || len(s.Volumes) > 0 || s.Preemptible || s.Rollout != nil && s.Rollout.Guard != nil {
		return errors.New("autoscale needs a stateless Service without preemption or a rollout guard")
	}
	if p.Mode != "" && p.Mode != "preview" && p.Mode != "apply" {
		return errors.New("autoscale.mode: use preview or apply")
	}
	if p.Min < 1 || p.Min < s.MinAvailable || p.Min > s.ReplicaCount() || p.Max < s.ReplicaCount() || p.Max > 1024 || p.MaxGrowth < 0 || p.MaxGrowth > p.Max {
		return errors.New("autoscale needs 1 <= min <= replicas <= max <= 1024, min >= minAvailable and maxGrowth within max")
	}
	if p.CPU < 0 || p.CPU > 100 || p.CPU != 0 && (s.Resources == nil || s.Resources.CPU <= 0 || len(s.Sidecars) > 0) {
		return errors.New("autoscale.cpu needs 1 to 100, a CPU reservation and no sidecars")
	}
	if p.ScaleDownDelay < 0 || p.ScaleDownWindow < 0 || p.ScaleDownDelay.D() > 7*24*time.Hour || p.ScaleDownWindow.D() > 7*24*time.Hour {
		return errors.New("autoscale scale-down durations must be within 7 days")
	}
	if p.CPU == 0 && len(p.Metrics)+len(p.Schedules) == 0 || len(p.Metrics) > 16 || len(p.Schedules) > 16 {
		return errors.New("autoscale needs CPU, metrics or schedules (up to 16 each)")
	}
	seen := map[string]bool{}
	for _, m := range p.Metrics {
		v := m.PerReplica + m.Threshold
		if ValidName(m.Name, 63) != nil || seen[m.Name] || m.PerReplica != 0 && m.Threshold != 0 || v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return errors.New("autoscale metrics need unique names and one positive perReplica or threshold target")
		}
		seen[m.Name] = true
	}
	for _, f := range p.Schedules {
		if _, err := ParseCron(f.Cron); err != nil || f.Min < p.Min || f.Min > p.Max {
			return errors.New("autoscale schedules need a valid cron and min within bounds")
		}
	}
	return nil
}
