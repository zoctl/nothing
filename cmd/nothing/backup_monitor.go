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
}

const monitorUsage = "-backup-report /absolute/file -backup-max-age DURATION [-drill-max-duration DURATION]"

func (m *backupMonitor) flags(fs *flag.FlagSet) {
	fs.StringVar(&m.path, "backup-report", "", "one trusted snapshot backup -authenticate-time -o json report")
	fs.DurationVar(&m.maxAge, "backup-max-age", 0, "maximum age of the reported backup request")
	fs.DurationVar(&m.maxDrill, "drill-max-duration", 0, "optional isolated recovery time budget")
}

func (m backupMonitor) reader(fs *flag.FlagSet) (func() diagnostic.BackupStatus, error) {
	var enabled, drill bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "backup-report", "backup-max-age":
			enabled = true
		case "drill-max-duration":
			enabled, drill = true, true
		}
	})
	if !enabled {
		return nil, nil
	}
	if !filepath.IsAbs(m.path) || filepath.Clean(m.path) != m.path || m.maxAge <= 0 || drill && m.maxDrill <= 0 {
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
	return m.check(data, time.Now())
}

// Accept the writer's single JSON record, not a status check, a standalone
// drill or a log of multiple runs. The report is trusted input, not signed
// evidence. Never pass its free text or an input error on to readers.
func (m backupMonitor) check(data []byte, now time.Time) diagnostic.BackupStatus {
	invalid := diagnostic.BackupStatus{Findings: []string{"expected one completed backup drill report with authenticated time"}}
	var r recoveryReport
	if json.Unmarshal(data, &r) != nil || r.Backup == nil {
		return invalid
	}
	// Reject duplicate, missing and unknown fields, including zero-valued
	// flags. Reports are exchanged verbatim, not re-serialized by a monitor.
	canonical, err := json.Marshal(r)
	if err != nil || !bytes.Equal(bytes.TrimSpace(data), canonical) {
		return invalid
	}
	b, p := r.Backup, r.Phases
	if r.SourceIndex == 0 || r.RecoveredIndex <= r.SourceIndex || r.Voters != 3 ||
		r.SeedWritten || r.ReplacementDrill || r.SecretsTested || r.Actions != (recoveryActions{}) || r.OverBudget || r.LimitSeconds != 0 ||
		r.Objects < 0 || r.Keys < 0 || r.Leases < 0 || !slices.Equal(r.Excluded, recoveryExclusions) ||
		p.Prepare < 0 || p.Restore <= 0 || p.Election <= 0 || p.Replicate <= 0 || p.Verify < 0 || p.Seed != 0 ||
		p.Prepare+p.Restore+p.Election+p.Replicate+p.Verify > r.IsolatedSeconds+1e-6 || r.IsolatedSeconds <= 0 ||
		!b.TimeAuthenticated || b.Started.IsZero() || b.Started.Location() != time.UTC || b.Started.Nanosecond() != 0 ||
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
