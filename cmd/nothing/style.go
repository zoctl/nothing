package main

import (
	"math"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// The look of top and ui: 256 colours (macOS Terminal has no true
// colour), rounded boxes, meters in eighths of a cell and sparklines.
// NO_COLOR, or output that isn't a terminal, leaves only the characters.
const (
	ansiReset   = "\x1b[0m"
	ansiBold    = "\x1b[1m"
	ansiReverse = "\x1b[7m"
	ansiGreen   = "\x1b[38;5;114m"
	ansiYellow  = "\x1b[38;5;221m"
	ansiRed     = "\x1b[38;5;203m"
	ansiCyan    = "\x1b[38;5;117m"
	ansiMagenta = "\x1b[38;5;183m"
	ansiDim     = "\x1b[38;5;245m"
	ansiFaint   = "\x1b[38;5;240m"                      // box lines
	ansiHead    = "\x1b[48;5;236m\x1b[38;5;250m\x1b[1m" // a table's headings
	ansiSel     = "\x1b[48;5;238m\x1b[1m"               // the selected row
	ansiBadge   = "\x1b[48;5;117m\x1b[38;5;235m\x1b[1m" // the program's name, the view's crumb
	ansiKey     = "\x1b[48;5;238m\x1b[38;5;117m\x1b[1m" // a key in the hints
	ansiMatch   = "\x1b[48;5;221m\x1b[38;5;235m"        // a search's match
	ansiTrack   = "\x1b[48;5;237m"                      // a meter's empty part
)

// paintIf is code around s when color is on.
func paintIf(color bool, code, s string) string {
	if !color || code == "" || s == "" {
		return s
	}
	return code + s + ansiReset
}

// level is green, yellow past 60% and red past 85%.
func level(frac float64) string {
	switch {
	case frac > 0.85:
		return ansiRed
	case frac > 0.6:
		return ansiYellow
	}
	return ansiGreen
}

var eighths = []rune(" ▏▎▍▌▋▊▉█")

// meter is frac of w cells filled in eighths of a cell, each cell colored
// by where it sits, so a fuller meter runs from green into red. A
// negative frac is unknown: an empty track.
func meter(frac float64, w int, color bool) string {
	filled := 0
	if frac > 0 {
		filled = int(math.Round(min(frac, 1) * float64(w*8)))
	}
	var b strings.Builder
	if color {
		b.WriteString(ansiTrack)
	}
	code := ""
	for k := range w {
		n := min(8, max(0, filled-k*8))
		if !color {
			if n == 0 {
				b.WriteRune('░')
			} else {
				b.WriteRune(eighths[n])
			}
			continue
		}
		if c := level(float64(k+1) / float64(w)); n > 0 && c != code {
			b.WriteString(c)
			code = c
		}
		b.WriteRune(eighths[n])
	}
	if color {
		b.WriteString(ansiReset)
	}
	return b.String()
}

var sparks = []rune("▁▂▃▄▅▆▇█")

// spark is the last w of vals (0 to 1 each, negative unknown) as a
// sparkline, right-aligned, each bar colored by its height.
func spark(vals []float64, w int, color bool) string {
	w = max(w, 0)
	if len(vals) > w {
		vals = vals[len(vals)-w:]
	}
	var b strings.Builder
	b.WriteString(strings.Repeat(" ", w-len(vals)))
	code := ""
	for _, v := range vals {
		if v < 0 || v != v {
			b.WriteByte(' ')
			continue
		}
		v = min(v, 1)
		if c := level(v); color && c != code {
			b.WriteString(c)
			code = c
		}
		b.WriteRune(sparks[min(len(sparks)-1, int(v*float64(len(sparks))))])
	}
	if color && code != "" {
		b.WriteString(ansiReset)
	}
	return b.String()
}

// badge is s on the accent color, a space either side.
func badge(s string, color bool) string {
	if !color {
		return s
	}
	return ansiBadge + " " + s + " " + ansiReset
}

// keyHint is a key and what it does: the key as a pill when in color,
// in angle brackets when not.
func keyHint(key, what string, color bool) string {
	if !color {
		return "<" + key + "> " + what
	}
	return ansiKey + " " + key + " " + ansiReset + " " + ansiDim + what + ansiReset
}

// dot is a colored state marker.
func dot(code string, color bool) string { return paintIf(color, code, "●") }

// phaseColor is an instance phase's color.
func phaseColor(phase string) string {
	switch phase {
	case spec.PhaseRunning:
		return ansiGreen
	case spec.PhaseFailed, spec.PhaseLost:
		return ansiRed
	case spec.PhaseSucceeded, spec.PhaseStopped:
		return ansiDim
	}
	return ansiYellow
}
