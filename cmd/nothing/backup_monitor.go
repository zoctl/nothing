package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"github.com/zoctl/nothing/internal/diagnostic"
)

type backupMonitor struct {
	path             string
	maxAge, maxDrill time.Duration
	replacementPath  string
	replacementAge   time.Duration
}

const monitorUsage = "-backup-report /absolute/file -backup-max-age DURATION [-drill-max-duration DURATION] [-replacement-report /absolute/file -replacement-max-age DURATION]"

func (m *backupMonitor) flags(fs *flag.FlagSet) {
	fs.StringVar(&m.path, "backup-report", "", "one trusted snapshot backup -authenticate-time -o json report")
	fs.DurationVar(&m.maxAge, "backup-max-age", 0, "maximum age of the reported backup request")
	fs.DurationVar(&m.maxDrill, "drill-max-duration", 0, "optional isolated recovery time budget")
	fs.StringVar(&m.replacementPath, "replacement-report", "", "one offline snapshot drill -replacement -o json report from a timed backup")
	fs.DurationVar(&m.replacementAge, "replacement-max-age", 0, "maximum age of the archive tested with Secret resealing")
}

func (m backupMonitor) reader(fs *flag.FlagSet) (func() diagnostic.BackupStatus, error) {
	var enabled, drill, replacement bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "backup-report", "backup-max-age":
			enabled = true
		case "drill-max-duration":
			enabled, drill = true, true
		case "replacement-report", "replacement-max-age":
			enabled, replacement = true, true
		}
	})
	if !enabled {
		return nil, nil
	}
	if !filepath.IsAbs(m.path) || filepath.Clean(m.path) != m.path || m.maxAge <= 0 || drill && m.maxDrill <= 0 ||
		replacement && (!filepath.IsAbs(m.replacementPath) || filepath.Clean(m.replacementPath) != m.replacementPath || m.replacementPath == m.path || m.replacementAge <= 0) {
		return nil, errors.New("backup monitoring requires " + monitorUsage)
	}
	return m.read, nil
}

func (m backupMonitor) read() diagnostic.BackupStatus {
	// A separate reader group may read the report but not modify it.
	data, err := readSnapshotInput(m.path, 16<<10, 0o037)
	if err != nil {
		return diagnostic.BackupStatus{Findings: []string{"backup drill report unavailable; check file and permissions"}}
	}
	now := time.Now()
	status := m.check(data, now)
	if m.replacementPath != "" && status.Point != nil {
		data, err := readSnapshotInput(m.replacementPath, 16<<10, 0o037)
		if err != nil {
			status.Findings = append(status.Findings, "replacement drill report unavailable; check file and permissions")
		} else {
			m.checkReplacement(&status, data, now)
		}
	}
	return status
}

// Reports are trusted input, not signed evidence. Require one verbatim
// record to reject duplicate, missing or unknown fields. Never pass free
// text or an input error on to readers.
func drillReport(data []byte) *recoveryReport {
	var r recoveryReport
	if json.Unmarshal(data, &r) != nil {
		return nil
	}
	canonical, err := json.Marshal(r)
	if err != nil || !bytes.Equal(bytes.TrimSpace(data), canonical) {
		return nil
	}
	p := r.Phases
	if r.SourceIndex == 0 || r.RecoveredIndex <= r.SourceIndex || r.SeedWritten || r.OverBudget ||
		r.Objects < 0 || r.Keys < 0 || r.Leases < 0 || !slices.Equal(r.Excluded, recoveryExclusions) ||
		p.Prepare < 0 || p.Restore <= 0 || p.Election <= 0 || p.Replicate <= 0 || p.Verify < 0 || p.Seed != 0 ||
		p.Prepare+p.Restore+p.Election+p.Replicate+p.Verify+p.SeedBoot > r.IsolatedSeconds+1e-6 || r.IsolatedSeconds <= 0 {
		return nil
	}
	// Older replacement reports predate the second election. Accept
	// them without claiming that the final seed booted.
	if (r.SeedBootIndex != 0 || p.SeedBoot != 0) &&
		(!r.ReplacementDrill || r.SeedBootIndex <= r.RecoveredIndex || p.SeedBoot <= 0) {
		return nil
	}
	return &r
}

func (m backupMonitor) check(data []byte, now time.Time) diagnostic.BackupStatus {
	invalid := diagnostic.BackupStatus{Findings: []string{"expected one completed backup drill report with authenticated time"}}
	r := drillReport(data)
	if r == nil || r.Backup == nil || r.ArchiveStarted != nil || r.Voters != 3 ||
		r.ReplacementDrill || r.SecretsTested || r.Actions != (recoveryActions{}) || r.LimitSeconds != 0 {
		return invalid
	}
	b := r.Backup
	if !b.TimeAuthenticated || b.Started.IsZero() || b.Started.Location() != time.UTC || b.Started.Nanosecond() != 0 ||
		b.Kept < 1 || b.Pruned < 0 || b.GapSeconds != nil && *b.GapSeconds < 0 ||
		b.Archive != fmt.Sprintf("nothing-auto-%020d-%s.enc", r.SourceIndex, b.Started.Format(backupTime)) {
		return invalid
	}
	age := now.Sub(b.Started)
	if age < 0 {
		return diagnostic.BackupStatus{Findings: []string{"backup request time is in the future"}}
	}
	status := diagnostic.BackupStatus{Findings: []string{}, Point: &diagnostic.BackupPoint{
		Index: r.SourceIndex, Started: b.Started, Kept: b.Kept, AgeSeconds: age.Seconds(), MaxAgeSeconds: m.maxAge.Seconds(),
		DrillSeconds: r.IsolatedSeconds, MaxDrillSeconds: m.maxDrill.Seconds(),
	}}
	if age > m.maxAge {
		status.Findings = append(status.Findings, "reported backup exceeds maximum age")
	}
	if m.maxDrill > 0 && r.IsolatedSeconds > m.maxDrill.Seconds() {
		status.Findings = append(status.Findings, "isolated drill exceeds time budget")
	}
	return status
}

func (m backupMonitor) checkReplacement(s *diagnostic.BackupStatus, data []byte, now time.Time) {
	r := drillReport(data)
	if r == nil || !validReplacement(r) {
		s.Findings = append(s.Findings, "expected one completed replacement drill report with authenticated time")
		return
	}
	started := *r.ArchiveStarted
	p := s.Point
	if r.SourceIndex > p.Index || started.After(p.Started) || r.SourceIndex == p.Index && !started.Equal(p.Started) {
		s.Findings = append(s.Findings, "replacement drill is inconsistent with reported backup")
		return
	}
	age := now.Sub(started)
	p.Replacement = &diagnostic.ReplacementPoint{
		Index: r.SourceIndex, Started: started, AgeSeconds: age.Seconds(), MaxAgeSeconds: m.replacementAge.Seconds(),
		DrillSeconds: r.IsolatedSeconds, Voters: r.Voters, SecretsResealed: r.Actions.SecretsResealed,
		SeedBootSeconds: r.Phases.SeedBoot,
	}
	if !r.SecretsTested && r.Actions.ClusterCAOmitted {
		s.Findings = append(s.Findings, "replacement drill omitted the cluster CA and had no other Secrets to reseal")
	} else if !r.SecretsTested {
		s.Findings = append(s.Findings, "replacement drill did not test Secret decryption")
	}
	if age > m.replacementAge {
		s.Findings = append(s.Findings, "replacement drill archive exceeds maximum age")
	}
	if m.maxDrill > 0 && r.IsolatedSeconds > m.maxDrill.Seconds() {
		s.Findings = append(s.Findings, "replacement drill exceeds time budget")
	}
}

func validReplacement(r *recoveryReport) bool {
	t := r.ArchiveStarted
	if !r.ReplacementDrill || r.Backup != nil || t == nil || t.IsZero() || t.Location() != time.UTC || t.Nanosecond() != 0 ||
		r.Voters != 3 && r.Voters != 5 || r.LimitSeconds < 0 || r.LimitSeconds > 0 && r.IsolatedSeconds > r.LimitSeconds {
		return false
	}
	a := r.Actions
	// Omitted Pools and the omitted signer don't appear in the count of recovered objects.
	left := r.Objects
	for _, n := range []int{a.SecretsResealed, a.NodesReset, a.InstancesStopped, a.MaintenanceCancelled, a.RoutesReset} {
		if n < 0 || n > left {
			return false
		}
		left -= n
	}
	return a.PoolsOmitted >= 0 && r.SecretsTested == (a.SecretsResealed > 0)
}
