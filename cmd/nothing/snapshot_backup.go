package main

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
)

func backupCredential(ctx context.Context, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("credential", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	path := fs.String("out", "", "")
	var expires string
	fs.Func("ttl", "lifetime for a backupKeysFile record", func(raw string) error {
		ttl, err := time.ParseDuration(raw)
		if err != nil || ttl < time.Minute || ttl > 30*24*time.Hour || expires != "" {
			return errors.New("need one lifetime from 1m to 720h")
		}
		expires = time.Now().UTC().Add(ttl).Format(time.RFC3339)
		return nil
	})
	if fs.Parse(args) != nil || fs.NArg() != 0 || *path == "" {
		return errors.New(snapshotUsage)
	}
	var b [32]byte
	rand.Read(b[:])
	token := []byte(server.BackupPrefix + hex.EncodeToString(b[:]))
	if err := publishSnapshot(ctx, *path, token); err != nil {
		return err
	}
	if expires != "" {
		_, err := fmt.Fprintf(out, "%x %s\n", sha256.Sum256(token), expires)
		return err
	}
	_, err := fmt.Fprintf(out, "backupTokenSHA256: \"%x\"\n", sha256.Sum256(token))
	return err
}

// Never fall back to agent discovery or an inherited administrator token.
func backupClient(token string) (*api.Client, error) {
	addr := os.Getenv("NOTHING_ADDR")
	if addr == "" {
		return nil, errors.New("backup requires HTTPS servers in NOTHING_ADDR")
	}
	return snapshotHTTP(found{addrs: strings.Split(addr, ","), ca: os.Getenv("NOTHING_CACERT"), token: token})
}

type backupOptions struct {
	dir, keyFile, tokenFile string
	keep                    int
	format                  string
	authenticateTime        bool
}

func scheduledBackup(ctx context.Context, out io.Writer, args []string, client func(string) (*api.Client, error)) error {
	var b backupOptions
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&b.dir, "dir", "", "")
	fs.StringVar(&b.keyFile, "key-file", "", "")
	fs.StringVar(&b.tokenFile, "token-file", "", "")
	fs.StringVar(&b.format, "o", "", "")
	fs.IntVar(&b.keep, "keep", 0, "")
	fs.BoolVar(&b.authenticateTime, "authenticate-time", false, "")
	online := fs.Bool("online", false, "")
	drill := fs.Bool("drill", false, "")
	every := fs.Duration("every", 0, "")
	if fs.Parse(args) != nil || fs.NArg() != 0 || !*online || !*drill || b.keep < 1 || b.keyFile == "" || b.tokenFile == "" ||
		(b.format != "" && b.format != "json") ||
		b.dir == "" || filepath.Clean(b.dir) != b.dir || (*every != 0 && *every < time.Minute) {
		return errors.New(snapshotUsage)
	}
	return backupLoop(ctx, *every, func() error { return b.run(ctx, out, client) })
}

func backupLoop(ctx context.Context, every time.Duration, run func() error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := run(); err != nil {
			return err
		}
		if every == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(every):
		}
	}
}

const backupTime = "20060102T150405Z"

func backupTimeSource(authenticated bool) string {
	if authenticated {
		return "authenticated"
	}
	return "filename only"
}

var backupName = regexp.MustCompile(`^nothing-auto-([0-9]{20})-([0-9]{8}T[0-9]{6}Z)\.enc$`)

type backupPoint struct {
	path          string
	index         uint64
	started       time.Time
	authenticated bool
}

// ReadDir sorts by name, so fixed-width Raft indexes order the points
// even across clock corrections. Never count a corrupt or foreign-key
// archive toward retention, or trust an index from a filename alone.
func (b backupOptions) history(ctx context.Context, aead cipher.AEAD) ([]backupPoint, error) {
	entries, err := os.ReadDir(b.dir)
	if err != nil {
		return nil, err
	}
	var points []backupPoint
	for _, e := range entries {
		m := backupName.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		path := filepath.Join(b.dir, e.Name())
		raw, stamp, err := openArchive(path, aead, true)
		if err != nil {
			return nil, fmt.Errorf("checking retained %s: %w", e.Name(), err)
		}
		if stamp != "" && stamp != m[2] {
			return nil, fmt.Errorf("retained checkpoint %s does not match authenticated start time", e.Name())
		}
		index, _, err := checkedCheckpoint(raw)
		started, timeErr := time.Parse(backupTime, m[2])
		if err != nil || timeErr != nil || fmt.Sprintf("%020d", index) != m[1] || (len(points) > 0 && index <= points[len(points)-1].index) {
			return nil, fmt.Errorf("invalid or duplicate retained checkpoint %s", e.Name())
		}
		points = append(points, backupPoint{path: path, index: index, started: started, authenticated: stamp != ""})
	}
	return points, nil
}

func lockBackups(path string) (*os.File, error) {
	return lockPrivateDir(path, "backup")
}

// A monitor must not take the writer's lock and make a scheduled run
// fail. A concurrent prune may give the reader a missing-file error.
func backupStatus(ctx context.Context, out io.Writer, args []string) error {
	var b backupOptions
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&b.dir, "dir", "", "")
	fs.StringVar(&b.keyFile, "key-file", "", "")
	limit := fs.Duration("max-age", 0, "")
	strict := fs.Bool("require-authenticated-time", false, "")
	format := fs.String("o", "", "")
	if fs.Parse(args) != nil || fs.NArg() != 0 || b.dir == "" || filepath.Clean(b.dir) != b.dir || b.keyFile == "" || *limit < 0 || (*format != "" && *format != "json") {
		return errors.New(snapshotUsage)
	}
	if _, err := privateDirInfo(b.dir, "backup"); err != nil {
		return err
	}
	aead, err := snapshotCipher(b.keyFile)
	if err != nil {
		return err
	}
	points, err := b.history(ctx, aead)
	if err != nil {
		return err
	}
	if len(points) == 0 {
		return errors.New("no scheduled backups found")
	}
	latest := points[len(points)-1]
	if *strict && !latest.authenticated {
		return errors.New("latest backup has no authenticated start time")
	}
	age := time.Since(latest.started)
	if age < 0 {
		return errors.New("latest backup time is in the future")
	}
	stale := *limit > 0 && age > *limit
	if *format == "json" {
		err = printJSON(out, struct {
			Count             int       `json:"count"`
			Index             uint64    `json:"index"`
			Started           time.Time `json:"started"`
			TimeAuthenticated bool      `json:"timeAuthenticated"`
			AgeSeconds        float64   `json:"ageSeconds"`
			Stale             bool      `json:"stale"`
		}{len(points), latest.index, latest.started, latest.authenticated, age.Seconds(), stale})
	} else {
		_, err = fmt.Fprintf(out, "verified %d backups; latest Raft index %d; checkpoint start %s (%s); age %s\n",
			len(points), latest.index, latest.started.Format(time.RFC3339), backupTimeSource(latest.authenticated), age.Round(time.Second))
	}
	if err != nil {
		return err
	}
	if stale {
		return errors.New("latest backup exceeds -max-age")
	}
	return nil
}

func (b backupOptions) run(ctx context.Context, out io.Writer, client func(string) (*api.Client, error)) error {
	d, err := lockBackups(b.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	aead, err := snapshotCipher(b.keyFile)
	if err != nil {
		return err
	}
	credential, err := readSnapshotFile(b.tokenFile, 128, true)
	token := strings.TrimSpace(string(credential))
	if err != nil || !server.ValidBackupToken(token) {
		return errors.New("backup requires a private snapshot credential file")
	}
	c, err := client(token)
	if err != nil {
		return err
	}
	defer c.HTTP.CloseIdleConnections()
	points, err := b.history(ctx, aead)
	if err != nil {
		return err
	}
	if !b.authenticateTime && len(points) > 0 && points[len(points)-1].authenticated {
		return errors.New("latest backup has authenticated time; keep -authenticate-time enabled")
	}
	start := time.Now().UTC()
	if b.authenticateTime {
		// Report exactly the time the archive authenticates.
		start = start.Truncate(time.Second)
	}
	raw, err := onlineSnapshot(ctx, c)
	if err != nil {
		return err
	}
	index, _, err := checkedCheckpoint(raw)
	if err != nil {
		return err
	}
	backup := &backupReport{Started: start, TimeAuthenticated: b.authenticateTime}
	if len(points) > 0 {
		prev := points[len(points)-1]
		if index <= prev.index {
			return errors.New("online checkpoint did not advance past the newest backup")
		}
		gap := start.Sub(prev.started).Seconds()
		backup.GapSeconds = &gap
	}
	name := fmt.Sprintf("nothing-auto-%020d-%s.enc", index, start.Format(backupTime))
	var stamp string
	if b.authenticateTime {
		stamp = start.Format(backupTime)
	}
	var report *recoveryReport
	err = publishChecked(ctx, filepath.Join(b.dir, name), sealArchive(aead, raw, stamp), func(tmp string) error {
		reopened, savedStamp, err := openArchive(tmp, aead, true)
		if err != nil {
			return err
		}
		if savedStamp != stamp || !bytes.Equal(raw, reopened) {
			return errors.New("checkpoint changed on disk")
		}
		_, data, err := checkedCheckpoint(reopened)
		if err != nil {
			return err
		}
		report, err = (recoveryOptions{}).run(ctx, "", index, data)
		return err
	})
	if err != nil {
		return err
	}
	// Publication has synced the directory. Only now can an older point go.
	prune := max(0, len(points)+1-b.keep)
	for _, p := range points[:prune] {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := os.Remove(p.path); err != nil {
			return fmt.Errorf("saved %s but retention failed: %w", name, err)
		}
	}
	if prune > 0 {
		if err := d.Sync(); err != nil {
			return err
		}
	}
	backup.Archive, backup.Kept, backup.Pruned = name, len(points)+1-prune, prune
	report.Backup = backup
	return report.write(out, b.format, 0)
}
