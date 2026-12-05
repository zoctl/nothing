package main

import (
	"math"
	"testing"
	"unicode/utf8"
)

// What the terminal sends and what logs hold is anything at all: nothing
// in the drawing code panics on it, and nothing drawn is wider than asked.
func FuzzDraw(f *testing.F) {
	f.Add("\x1b[31mred\x1b[0m\ttab \x1b]0;title\x07 日本語", 10, 0.5)
	f.Add("\x1b[", 0, math.NaN())
	f.Add("\x1b[1;5A\x1bOP\x7f\r", -3, math.Inf(1))
	f.Fuzz(func(t *testing.T, s string, w int, frac float64) {
		w %= 300
		decodeKeys([]byte(s))
		line := cleanLine(s)
		for _, color := range []bool{false, true} {
			clip(s, w, color)
			clip(line, w, color)
			meter(frac, w, color)
			spark([]float64{frac, -frac, 0, math.NaN(), 1e300}, w, color)
		}
		pad(s, w)
		got := fit(line, w)
		if w >= 0 && utf8.ValidString(line) && utf8.RuneCountInString(got) > w {
			t.Fatalf("fit(%q, %d) = %q", line, w, got)
		}
	})
}
