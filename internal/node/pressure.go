package node

import (
	"strconv"
	"strings"
)

// PSI's some line counts time with at least one task stalled on the
// resource. The full line (all tasks stalled) isn't interchangeable.
func psiPercent(data []byte) (float64, bool) {
	line, _, _ := strings.Cut(string(data), "\n")
	fields := strings.Fields(line)
	if len(fields) < 2 || fields[0] != "some" {
		return 0, false
	}
	value, ok := strings.CutPrefix(fields[1], "avg10=")
	p, err := strconv.ParseFloat(value, 64)
	return p, ok && err == nil && p >= 0 && p <= 100
}

// Count blocks reserved for privileged callers as unavailable. Avoid
// multiplying a filesystem's block count by 100 in integer arithmetic.
func diskPercent(blocks, available uint64) (float64, bool) {
	if blocks == 0 || available > blocks {
		return 0, false
	}
	return 100 * float64(blocks-available) / float64(blocks), true
}

// Report states rather than changing samples, so a steady node doesn't
// write to Raft on every heartbeat. Never reuse a previous clear reading.
func readPressure(limits map[string]int, dir string) map[string]string {
	return samplePressure(limits, func(resource string) (float64, bool) { return pressurePercent(resource, dir) })
}

func samplePressure(limits map[string]int, read func(string) (float64, bool)) map[string]string {
	if len(limits) == 0 {
		return nil
	}
	states := make(map[string]string, len(limits))
	for resource, limit := range limits {
		p, ok := read(resource)
		state := "clear"
		if !ok {
			state = "unknown"
		} else if p >= float64(limit) {
			state = "high"
		}
		states[resource+"Pressure"] = state
	}
	return states
}
