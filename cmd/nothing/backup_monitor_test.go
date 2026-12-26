package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func drillRecord(t *testing.T, at time.Time) string {
	t.Helper()
	r := recoveryReport{SourceIndex: 7, RecoveredIndex: 9, Voters: 3, IsolatedSeconds: 2,
		Backup: &backupReport{Started: at, TimeAuthenticated: true, Kept: 1,
			Archive: fmt.Sprintf("nothing-auto-%020d-%s.enc", 7, at.Format(backupTime))}}
	r.Phases.Restore, r.Phases.Election, r.Phases.Replicate = .1, .4, .1
	var out bytes.Buffer
	if err := r.write(&out, "json", 0); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func TestBackupMonitor(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	m := backupMonitor{maxAge: time.Hour, maxDrill: 2 * time.Second}
	record := drillRecord(t, at)
	deadline := at.Add(m.maxAge)
	if got := m.check([]byte(record), deadline); got.Point == nil || len(got.Findings) != 0 || got.Point.AgeSeconds != 3600 {
		t.Fatalf("budget boundary: %+v", got)
	}
	m.maxDrill--
	if got := m.check([]byte(record), deadline.Add(1)); got.Point == nil || len(got.Findings) != 2 {
		t.Fatalf("missed breaches: %+v", got)
	}
	if got := m.check([]byte(record), at.Add(-1)); got.Point != nil || len(got.Findings) != 1 || !strings.Contains(got.Findings[0], "future") {
		t.Fatalf("accepted future report: %+v", got)
	}
	for _, change := range [][2]string{
		{`"sourceIndex":7`, `"sourceIndex":8`}, {`"recoveredIndex":9`, `"recoveredIndex":7`},
		{`"voters":3`, `"voters":2`}, {`"voters":3`, `"voters":2,"voters":3`},
		{`"seedWritten":false,`, ``}, {`"seedWritten":false`, `"seedWritten":true`},
		{`"seedWritten":false`, `"seedWritten":false,"replacementDrill":true`},
		{`"timeAuthenticated":true`, `"timeAuthenticated":false`}, {`"kept":1`, `"kept":0`},
		{`"restore":0.1`, `"restore":-1`}, {`"election":0.4`, `"election":3`},
		{`"isolatedSeconds":2`, `"isolatedSeconds":0`}, {`T030405Z.enc`, `T030406Z.enc`},
		{`"gapSeconds":null`, `"gapSeconds":-5`}, {`"leases":0`, `"leases":-1`},
		{`"later writes"`, `"private-data"`}, {`"backup":`, `"private-data":`},
		{`"backup":`, `"private-data":true,"backup":`},
	} {
		bad := strings.Replace(record, change[0], change[1], 1)
		if got := m.check([]byte(bad), deadline); bad == record || got.Point != nil || len(got.Findings) != 1 || strings.Contains(got.Findings[0], "private-data") {
			t.Errorf("failed rejection for %s", change[0])
		}
	}
}

func TestReplacementMonitor(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	latest := now.Add(-time.Minute)
	older := now.Add(-2 * time.Hour)
	backup := drillRecord(t, latest)
	var r recoveryReport
	if err := json.Unmarshal([]byte(backup), &r); err != nil {
		t.Fatal(err)
	}
	r.Backup = nil
	r.SourceIndex = 6
	r.Voters = 5
	r.ArchiveStarted = &older
	r.ReplacementDrill = true
	r.Objects = 1
	r.SecretsTested = true
	r.Actions.SecretsResealed = 1
	r.IsolatedSeconds = 3
	legacy, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	r.SeedBootIndex, r.Phases.SeedBoot = 11, .5
	var line bytes.Buffer
	if err := r.write(&line, "json", time.Minute); err != nil {
		t.Fatal(err)
	}
	m := backupMonitor{maxAge: time.Hour, maxDrill: 3 * time.Second, replacementAge: 2 * time.Hour}
	status := m.check([]byte(backup), now)
	m.checkReplacement(&status, legacy, now)
	if len(status.Findings) != 0 || status.Point.Replacement == nil || status.Point.Replacement.SeedBootSeconds != 0 {
		t.Fatal("invalid legacy drill result", status)
	}
	m.checkReplacement(&status, line.Bytes(), now)
	if len(status.Findings) != 0 || status.Point.Replacement == nil || status.Point.Replacement.Index != 6 || status.Point.Replacement.SeedBootSeconds != .5 {
		t.Fatal(status)
	}
	path := write(t, "backup", backup)
	other := write(t, "replacement", line.String())
	base := []string{"-backup-report", path, "-backup-max-age", "1h"}
	args := append(base, "-replacement-report", other, "-replacement-max-age", "3h")
	text, err := runDoctor(t, doctorCluster(), args...)
	if err != nil || !strings.Contains(text, "replacement drill: index 6") || !strings.Contains(text, "5 voters, 1 Secrets resealed") || !strings.Contains(text, "seed boot and replication: 0.500s") {
		t.Fatal(text, err)
	}
	for _, bad := range [][]string{args[:6], args[4:], append(args, "-replacement-max-age", "0"), append(args, "-replacement-report", path), append(args, "-replacement-report", "relative")} {
		if out, err := runDoctor(t, nil, bad...); err == nil || out != "" {
			t.Fatal("invalid replacement flags accepted")
		}
	}
	out, err := runDoctor(t, doctorCluster(), append(args, "-drill-max-duration", "2s", "-replacement-max-age", "1h", "-o", "json")...)
	var report doctorReport
	if err == nil || json.Unmarshal([]byte(out), &report) != nil || len(report.Findings) != 2 || report.Backup == nil || report.Backup.Replacement == nil || report.Backup.Replacement.Voters != 5 {
		t.Fatal(out)
	}
	for _, change := range [][2]string{
		{`"sourceIndex":6`, `"sourceIndex":8`}, {`"sourceIndex":6`, `"sourceIndex":7`},
		{`"seedBootIndex":11,`, ``}, {`"seedBootIndex":11`, `"seedBootIndex":9`},
		{`,"seedBoot":0.5`, ``}, {`"seedBoot":0.5`, `"seedBoot":-1`}, {`"seedBoot":0.5`, `"seedBoot":2.5`},
		{`"voters":5`, `"voters":4`}, {`"limitSeconds":60`, `"limitSeconds":1`},
		{`"objects":1`, `"objects":0`}, {`"secretsTested":true`, `"secretsTested":false`},
		{`"overBudget":false`, `"overBudget":true`}, {`"poolsOmitted":0`, `"poolsOmitted":-1`},
		{`"replacementDrill":true,`, ``}, {`"archiveStarted":`, `"private-data":`},
		{older.Format(time.RFC3339), now.Format(time.RFC3339)},
	} {
		bad := strings.Replace(line.String(), change[0], change[1], 1)
		s := m.check([]byte(backup), now)
		m.checkReplacement(&s, []byte(bad), now)
		if s.Point.Replacement != nil || len(s.Findings) != 1 || strings.Contains(s.Findings[0], "private-data") {
			t.Fatal(change[0], s)
		}
	}
	m.path, m.replacementPath = path, other
	r.Actions.SecretsResealed = 0
	r.SecretsTested = false
	r.SourceIndex = 7
	r.ArchiveStarted = &latest
	line.Reset()
	if err := r.write(&line, "json", 0); err != nil {
		t.Fatal(err)
	}
	snapshotWrite(t, other, line.Bytes())
	if s := m.read(); s.Point.Replacement == nil || len(s.Findings) != 1 || !strings.Contains(s.Findings[0], "Secret decryption") {
		t.Fatal(s)
	}
	r.Actions.ClusterCAOmitted = true
	line.Reset()
	if err := r.write(&line, "json", 0); err != nil {
		t.Fatal(err)
	}
	snapshotWrite(t, other, line.Bytes())
	if s := m.read(); s.Point.Replacement == nil || len(s.Findings) != 1 || !strings.Contains(s.Findings[0], "no other Secrets to reseal") {
		t.Fatal(s)
	}
	if err := os.Chmod(other, 0644); err != nil {
		t.Fatal(err)
	}
	if s := m.read(); s.Point.Replacement != nil || len(s.Findings) != 1 || !strings.Contains(s.Findings[0], "unavailable") {
		t.Fatal(s)
	}
}

func TestDoctorBackup(t *testing.T) {
	record := drillRecord(t, time.Now().UTC().Truncate(time.Second).Add(-30*time.Minute))
	path := write(t, "private-data", record)
	if err := os.Chmod(path, 0640); err != nil {
		t.Fatal(err)
	}
	args := []string{"-backup-report", path, "-backup-max-age", "1h"}
	text, err := runDoctor(t, doctorCluster(), args...)
	if err != nil || !strings.Contains(text, "reported backup: index 7") || !strings.Contains(text, "isolated drill 2.000s") || strings.Contains(text, ".enc") {
		t.Fatalf("%v: %s", err, text)
	}
	out, err := runDoctor(t, doctorCluster(), "-backup-report", path, "-backup-max-age", "5m", "-drill-max-duration", "1s", "-o", "json")
	var report doctorReport
	if err == nil || json.Unmarshal([]byte(out), &report) != nil || report.OK || report.Backup == nil || report.Backup.Index != 7 || len(report.Findings) != 2 || strings.Contains(out, ".enc") {
		t.Fatal(out)
	}
	for _, finding := range report.Findings {
		if finding.Check != "backup" || finding.Object != "cluster" {
			t.Fatal(finding)
		}
	}
	for _, bad := range [][]string{{"-backup-report", path}, {"-backup-max-age", "1h"}, {"-drill-max-duration", "1s"}, {"-backup-report", "relative", "-backup-max-age", "1h"}, {"-backup-report", path, "-backup-max-age", "0"}, append(args, "-drill-max-duration", "0")} {
		if out, err := runDoctor(t, nil, bad...); err == nil || out != "" {
			t.Error("accepted invalid flags")
		}
	}
	link := filepath.Join(t.TempDir(), "private-data")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	unavailable := func(p string) {
		t.Helper()
		out, err := runDoctor(t, doctorCluster(), "-backup-report", p, "-backup-max-age", "1h", "-o", "json")
		var r doctorReport
		if err == nil || json.Unmarshal([]byte(out), &r) != nil || r.OK || r.Backup != nil || r.ReadyVoters != 1 || len(r.Findings) != 1 || r.Findings[0].Check != "backup" {
			t.Fatal(out)
		}
	}
	unavailable(link)
	unavailable(path + ".missing")
	unavailable(filepath.Dir(path))
	for _, mode := range []os.FileMode{0644, 0660} {
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
		unavailable(path)
	}
	for _, bad := range []string{"", "private-data", `{"stale":false}`, record + record, record + strings.Repeat(" ", 16<<10)} {
		unavailable(write(t, "private-data", bad))
	}
}
