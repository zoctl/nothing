package node

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestTailLines(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "main.log")
	os.WriteFile(p+".1", []byte("a\nb\nc\n"), 0o600)
	// Long lines cross the 32K reads.
	long := strings.Repeat("x", 40<<10)
	os.WriteFile(p, []byte("d\n"+long+"\nf"), 0o600)
	for n, want := range map[int]string{
		0: "",
		1: "f",
		2: long + "\nf",
		3: "d\n" + long + "\nf",
		4: "c\nd\n" + long + "\nf",
		9: "a\nb\nc\nd\n" + long + "\nf",
	} {
		got, _, err := tailLines(p, n)
		if err != nil || string(got) != want {
			t.Errorf("tailLines(%d) = %.40q, %v; want %.40q", n, got, err, want)
		}
	}
	os.WriteFile(p, []byte("g\nh\n"), 0o600)
	if got, _, _ := tailLines(p, 1); string(got) != "h\n" {
		t.Errorf("%q", got)
	}
	if got, _, _ := tailLines(p, 3); string(got) != "c\ng\nh\n" {
		t.Errorf("%q", got)
	}
	if _, _, err := tailLines(filepath.Join(dir, "none.log"), 1); err == nil {
		t.Error("no log, no error")
	}
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// Following goes on from where the tail ended: what's written between the
// two, a rotation included, isn't lost.
func TestFollowStartsWhereTailEnded(t *testing.T) {
	p := filepath.Join(t.TempDir(), "main.log")
	os.WriteFile(p, []byte("a\nb\n"), 0o600)
	for _, rotate := range []bool{false, true} {
		got, pos, err := tailLines(p, 1)
		if err != nil || string(got) != "b\n" {
			t.Fatalf("%q %v", got, err)
		}
		f, _ := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0o600)
		f.WriteString("between\n")
		f.Close()
		if rotate {
			os.Rename(p, p+".1")
			os.WriteFile(p, []byte("after\n"), 0o600)
		}
		var out syncBuf
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { follow(ctx, p, pos, &out, nil); close(done) }()
		want := "between\n"
		if rotate {
			want += "after\n"
		}
		waitFor(t, "what was written since the tail", func() bool { return out.String() == want })
		cancel()
		<-done
		os.WriteFile(p, []byte("a\nb\n"), 0o600)
	}
}

// A log that can't be written (a full disk) never stops the run's output
// from being read: the run would block on its pipe for good.
func TestRotatorSwallowsWriteErrors(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "logs", "main.log")
	os.Mkdir(filepath.Dir(p), 0o700)
	r, err := newRotator(p, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if n, err := r.Write([]byte("12345678")); n != 8 || err != nil {
		t.Fatal(n, err)
	}
	// The directory goes: the rotation can't make the new file.
	os.RemoveAll(filepath.Dir(p))
	if n, err := r.Write([]byte("lost")); n != 4 || err != nil {
		t.Fatalf("write with no directory: %d %v", n, err)
	}
	// And comes back: the log goes on.
	os.Mkdir(filepath.Dir(p), 0o700)
	if n, err := r.Write([]byte("back")); n != 4 || err != nil {
		t.Fatalf("write once it's back: %d %v", n, err)
	}
	if b, _ := os.ReadFile(p); string(b) != "back" {
		t.Fatalf("log %q", b)
	}
	r.Close()
	if _, err := r.Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("write after close: %v", err)
	}
}

// The last n lines of random logs, read a few bytes at a time so the
// lines fall across the reads every way they can.
func TestTailLinesAcrossReads(t *testing.T) {
	defer func(n int64) { tailChunk = n }(tailChunk)
	rng := rand.New(rand.NewSource(3))
	p := filepath.Join(t.TempDir(), "log")
	for round := range 1500 {
		tailChunk = int64(1 + rng.Intn(9))
		var all []byte
		for range rng.Intn(30) {
			all = append(all, strings.Repeat("x", rng.Intn(6))...)
			all = append(all, '\n')
		}
		if rng.Intn(2) == 0 {
			all = append(all, strings.Repeat("y", 1+rng.Intn(5))...) // a line not ended yet
		}
		cut := 0
		if i := bytes.LastIndexByte(all[:rng.Intn(len(all)+1)], '\n'); i >= 0 {
			cut = i + 1 // the rotated file ends on a line
		}
		os.WriteFile(p+".1", all[:cut], 0o600)
		os.WriteFile(p, all[cut:], 0o600)
		lines := bytes.SplitAfter(all, []byte("\n"))
		if len(lines[len(lines)-1]) == 0 {
			lines = lines[:len(lines)-1]
		}
		for _, n := range []int{1, 2, 3, rng.Intn(40), len(lines), len(lines) + 1} {
			var want []byte
			if n > 0 {
				want = bytes.Join(lines[max(0, len(lines)-n):], nil)
			}
			got, _, err := tailLines(p, n)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("round %d, %d bytes a read: last %d lines of %q + %q: %q, %v; want %q", round, tailChunk, n, all[:cut], all[cut:], got, err, want)
			}
		}
	}
}
