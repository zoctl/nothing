package main

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

var metricDecimal = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?$`)

func metricNumber(raw string) (float64, bool) {
	if !metricDecimal.MatchString(raw) {
		return 0, false
	}
	v, err := strconv.ParseFloat(raw, 64)
	// Never interpret underflow as an idle queue.
	return v, err == nil && !math.IsInf(v, 0) && (v != 0 || strings.Trim(raw, "0.") == "")
}

// A trusted collector publishes one complete snapshot by rename. It
// supplies readings only: the CLI owns the targets and write credentials.
func (obs *scaleObservation) readMetrics(path string, s *spec.Service) error {
	const maxBytes = 64 << 10
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > maxBytes {
		return errors.New("metrics: want a regular file of at most 64 KiB")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return err
	}
	if len(b) == 0 || len(b) > maxBytes || b[len(b)-1] != '\n' {
		return errors.New("metrics: empty, oversized or incomplete file")
	}
	header, body, _ := strings.Cut(string(b), "\n")
	h := strings.Fields(header)
	if len(h) != 4 || h[0] != s.Ref() || h[1] != strconv.FormatUint(s.UID, 10) || h[2] != strconv.FormatUint(s.Version, 10) {
		return fmt.Errorf("metrics: expected %s %d %d and an RFC3339 timestamp", s.Ref(), s.UID, s.Version)
	}
	obs.measured, err = time.Parse(time.RFC3339, h[3])
	if err != nil || obs.measured.After(time.Now()) {
		return errors.New("metrics: invalid or future timestamp")
	}
	obs.metrics = make(map[string]float64)
	for line := range strings.Lines(body) {
		fields := strings.Fields(line)
		if len(fields) != 2 || spec.ValidName(fields[0], 63) != nil {
			return errors.New("metrics: expected NAME VALUE per line")
		}
		name := fields[0]
		if _, ok := obs.metrics[name]; ok {
			return fmt.Errorf("metrics: duplicate reading for %s", name)
		}
		v, ok := metricNumber(fields[1])
		if !ok {
			return fmt.Errorf("metrics: expected a nonnegative decimal for %s", name)
		}
		obs.metrics[name] = v
	}
	return nil
}
