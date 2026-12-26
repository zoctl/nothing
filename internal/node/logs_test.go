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
	"syscall"
	"testing"
	"time"
)

func testLog(t testing.TB, path string) *logReader {
	t.Helper()
	l, err := openLog(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.close)
	return l
}

func TestTailLines(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "main.log")
	os.WriteFile(p+".1", []byte("a\nb\nc\n"), 0o600)
	// Long lines cross the 32K reads.
	long := strings.Repeat("x", 40<<10)
	os.WriteFile(p, []byte("d\n"+long+"\nf"), 0o600)
	l := testLog(t, p)
	for n, want := range map[int]string{
		0: "",
		1: "f",
		2: long + "\nf",
		3: "d\n" + long + "\nf",
		4: "c\nd\n" + long + "\nf",
		9: "a\nb\nc\nd\n" + long + "\nf",
	} {
		got, _, err := l.tailLines(n)
		if err != nil || string(got) != want {
			t.Errorf("tailLines(%d) = %.40q, %v; want %.40q", n, got, err, want)
		}
	}
	os.WriteFile(p, []byte("g\nh\n"), 0o600)
	if got, _, _ := l.tailLines(1); string(got) != "h\n" {
		t.Errorf("%q", got)
	}
	if got, _, _ := l.tailLines(3); string(got) != "c\ng\nh\n" {
		t.Errorf("%q", got)
	}
	if _, err := openLog(filepath.Join(dir, "none.log")); err == nil {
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
		l := testLog(t, p)
		got, pos, err := l.tailLines(1)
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
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { l.follow(ctx, pos, &out, nil); close(done) }()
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

func TestLogReaderPinnedRotation(t *testing.T) {
	dir := t.TempDir()
	logs, old := filepath.Join(dir, ".logs"), filepath.Join(dir, "old")
	path := filepath.Join(logs, "main.log")
	handoffFile(t, path, "one\n")
	handoffFile(t, path+".1", "zero\n")
	l := testLog(t, path)
	if err := os.Rename(logs, old); err != nil {
		t.Fatal(err)
	}
	handoffFile(t, path, "replacement\n")
	handoffFile(t, path+".1", "other\n")
	if got, _, err := l.tail(100); err != nil || string(got) != "zero\none\n" {
		t.Fatalf("bytes %q, %v", got, err)
	}
	got, pos, err := l.tailLines(2)
	if err != nil || string(got) != "zero\none\n" {
		t.Fatalf("lines %q, %v", got, err)
	}
	p := filepath.Join(old, "main.log")
	if err := os.Rename(p, p+".1"); err != nil {
		t.Fatal(err)
	}
	handoffFile(t, p, "two\n")
	// The descriptor opened by the request is now .1, not a second copy.
	if got, _, err := l.tailLines(2); err != nil || string(got) != "one\n" {
		t.Fatalf("during rotation %q, %v", got, err)
	}
	var out syncBuf
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan struct{})
	go func() { l.follow(ctx, pos, &out, nil); close(done) }()
	defer func() { cancel(); <-done }()
	waitFor(t, "first rotation", func() bool { return out.String() == "two\n" })
	if err := os.Rename(p, p+".1"); err != nil {
		t.Fatal(err)
	}
	handoffFile(t, p, "three\n")
	waitFor(t, "second rotation", func() bool { return out.String() == "two\nthree\n" })
	if err := os.RemoveAll(old); err != nil {
		t.Fatal(err)
	}
	<-done
	if ctx.Err() != nil || out.String() != "two\nthree\n" {
		t.Fatalf("after removal: %q, %v", out.String(), ctx.Err())
	}
}

func TestLogReaderRejectsLinks(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "main.log")
	target := filepath.Join(dir, "other.log")
	handoffFile(t, target, "other\n")
	link := filepath.Join(t.TempDir(), ".logs")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	if l, err := openLog(filepath.Join(link, "other.log")); err == nil {
		l.close()
		t.Fatal("opened directory link")
	}
	for name, makeFile := range map[string]func(string) error{
		"symlink":  func(path string) error { return os.Symlink("other.log", path) },
		"hardlink": func(path string) error { return os.Link(target, path) },
		"fifo":     func(path string) error { return syscall.Mkfifo(path, 0600) },
	} {
		t.Run(name, func(t *testing.T) {
			handoffFile(t, p, "ok\n")
			if err := makeFile(p + ".1"); err != nil {
				t.Fatal(err)
			}
			defer os.Remove(p + ".1")
			l := testLog(t, p)
			got, pos, err := l.tailLines(2)
			if err != nil || string(got) != "ok\n" {
				t.Fatalf("lines %q, %v", got, err)
			}
			if got, _, err := l.tail(100); err != nil || string(got) != "ok\n" {
				t.Fatalf("bytes %q, %v", got, err)
			}
			if err := os.Rename(p+".1", p); err != nil {
				t.Fatal(err)
			}
			defer os.Remove(p)
			if other, err := openLog(p); err == nil {
				other.close()
				t.Fatal("opened replacement")
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			var out bytes.Buffer
			l.follow(ctx, pos, &out, nil)
			if ctx.Err() != nil || out.Len() != 0 {
				t.Fatalf("follow %q, %v", out.String(), ctx.Err())
			}
		})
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
	handoffFile(t, p, "")
	l := testLog(t, p)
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
			got, _, err := l.tailLines(n)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("round %d, %d bytes a read: last %d lines of %q + %q: %q, %v; want %q", round, tailChunk, n, all[:cut], all[cut:], got, err, want)
			}
		}
	}
}
