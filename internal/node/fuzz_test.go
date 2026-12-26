package node

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// What /proc, ps and vm_stat print is read without a panic whatever it is.
func FuzzUsageParsers(f *testing.F) {
	f.Add("1 (a b) c) S 0 1 1 0 -1 4194560 1 2 3 4 5 6 7 8 20 0 1 0 9 1000 25 18446744073709551615", "abc")
	f.Add("cpu  1 2 3 4 5 6 7 8 9 10\nMemTotal: 10 kB\nMemAvailable: 20 kB\n0::/nothing/abc\n1:cpu:/x-abc.scope", "abc")
	f.Add("  1 0 1 100 1-02:03:04,5 1,5\nMach Virtual Memory Statistics: (page size of 16384 bytes)\nPages active: 5.\n", "")
	f.Fuzz(func(t *testing.T, b, id string) {
		parsePidStat(1, b, 4096)
		parseCPUStat(b)
		parseMeminfo(b)
		parseLoad(b)
		parsePS(b)
		parseCPUTime(b)
		parseVMStat(b)
		inCgroup(b, id)
		parseSignal(b)
		NormalizeImage(b)
	})
}

// The last n lines of a log are its last n lines, however it's cut into
// the rotated file and the current one.
func FuzzTailLines(f *testing.F) {
	f.Add([]byte("a\nb\n"), []byte("c\nd"), 3)
	f.Add([]byte(""), []byte("\n\n\n"), 2)
	// Three bytes at a time, then six, twelve: lines cross the reads.
	defer func(n int64) { tailChunk = n }(tailChunk)
	tailChunk = 3
	f.Fuzz(func(t *testing.T, old, cur []byte, n int) {
		n %= 50
		p := filepath.Join(t.TempDir(), "log")
		if len(old) > 0 && old[len(old)-1] != '\n' {
			old = append(old, '\n') // a rotated file ends on a line
		}
		if err := os.WriteFile(p+".1", old, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, cur, 0o600); err != nil {
			t.Fatal(err)
		}
		l := testLog(t, p)
		got, _, err := l.tailLines(n)
		if err != nil {
			t.Fatal(err)
		}
		all := append(bytes.Clone(old), cur...)
		lines := bytes.SplitAfter(all, []byte("\n"))
		if len(lines) > 0 && len(lines[len(lines)-1]) == 0 {
			lines = lines[:len(lines)-1]
		}
		var want []byte
		if n > 0 {
			want = bytes.Join(lines[max(0, len(lines)-n):], nil)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("last %d lines of %q + %q: %q, want %q", n, old, cur, got, want)
		}
		l.tail(int64(max(n, 0)))
	})
}
