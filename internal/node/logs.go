package node

import (
	"bytes"
	"io"
	"os"
	"sync"
)

// rotator is a log file that moves to <name>.1 when it passes max bytes.
type rotator struct {
	mu   sync.Mutex
	path string
	max  int64
	f    *os.File // nil after a failed rotation, until the file can be made again
	size int64
	done bool
}

func newRotator(path string, max int64) (*rotator, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &rotator{path: path, max: max, f: f, size: st.Size()}, nil
}

func (r *rotator) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return 0, os.ErrClosed
	}
	// A write that fails (a full disk) is dropped and reported as written:
	// an error would stop whoever copies the run's output here, and the
	// run would then block on its pipe for good.
	if r.f != nil && r.size+int64(len(p)) > r.max && r.size > 0 {
		r.f.Close()
		r.f = nil
		os.Rename(r.path, r.path+".1")
	}
	if r.f == nil {
		f, err := os.OpenFile(r.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
		if err != nil {
			return len(p), nil
		}
		r.f, r.size = f, 0
	}
	n, _ := r.f.Write(p)
	r.size += int64(n)
	return len(p), nil
}

func (r *rotator) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.done = true
	if r.f == nil {
		return nil
	}
	err := r.f.Close()
	r.f = nil
	return err
}

// logPos is where a read of the log ended, for follow to go on from.
type logPos struct {
	fi  os.FileInfo
	end int64
}

// tail returns up to n bytes from the end of the log, reaching into the
// rotated file when the current one is short.
func tail(path string, n int64) ([]byte, logPos, error) {
	cur, pos, err := lastBytes(path, n)
	if err != nil {
		return nil, pos, err
	}
	if int64(len(cur)) < n {
		if old, _, err := lastBytes(path+".1", n-int64(len(cur))); err == nil {
			cur = append(old, cur...)
		}
	}
	return cur, pos, nil
}

// tailLines returns the last n lines of the log, reaching into the
// rotated file when the current one has fewer; a last line without its
// newline counts.
func tailLines(path string, n int) ([]byte, logPos, error) {
	cur, got, pos, err := lastLines(path, n)
	if err != nil {
		return nil, pos, err
	}
	if got < n {
		if old, _, _, err := lastLines(path+".1", n-got); err == nil {
			cur = append(old, cur...)
		}
	}
	return cur, pos, nil
}

// tailChunk is how much lastLines reads first; each read after it is
// twice the one before, up to 1 MiB.
var tailChunk = int64(32 << 10)

var newline = []byte{'\n'}

// lastLines reads path backwards until it has n lines, and says how many
// it found.
func lastLines(path string, n int) ([]byte, int, logPos, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, logPos{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, 0, logPos{}, err
	}
	pos := logPos{fi: st, end: st.Size()}
	if n <= 0 {
		return nil, 0, pos, nil
	}
	// Chunks from the end, each read and searched once: newest first.
	var chunks [][]byte
	join := func(first []byte) []byte {
		if len(chunks) == 0 {
			return first
		}
		size := len(first)
		for _, c := range chunks {
			size += len(c)
		}
		buf := make([]byte, 0, size)
		buf = append(buf, first...)
		for i := len(chunks) - 1; i >= 0; i-- {
			buf = append(buf, chunks[i]...)
		}
		return buf
	}
	seen, size := 0, tailChunk
	for end := st.Size(); end > 0; size = min(size*2, 1<<20) {
		start := max(0, end-size)
		chunk := make([]byte, end-start)
		if _, err := f.ReadAt(chunk, start); err != nil && err != io.EOF {
			return nil, 0, pos, err
		}
		// The newline ending the last line doesn't start another.
		body := chunk
		if end == st.Size() && body[len(body)-1] == '\n' {
			body = body[:len(body)-1]
		}
		// Counted first, which goes many bytes at a time: only the chunk
		// the first of the lines is in gets looked through for it.
		if c := bytes.Count(body, newline); seen+c < n {
			seen += c
			chunks, end = append(chunks, chunk), start
			continue
		}
		for i := len(body) - 1; i >= 0; i-- {
			if body[i] == '\n' {
				if seen++; seen == n {
					return join(chunk[i+1:]), n, pos, nil
				}
			}
		}
		chunks, end = append(chunks, chunk), start
	}
	buf := join(nil)
	if len(buf) == 0 {
		return nil, 0, pos, nil
	}
	lines := bytes.Count(buf, newline)
	if buf[len(buf)-1] != '\n' {
		lines++
	}
	return buf, lines, pos, nil
}

func lastBytes(path string, n int64) ([]byte, logPos, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, logPos{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, logPos{}, err
	}
	// Up to the size it had just now and no further, so the position is
	// exactly where this read ended.
	pos := logPos{fi: st, end: st.Size()}
	off := max(st.Size()-n, 0)
	buf := make([]byte, st.Size()-off)
	k, err := f.ReadAt(buf, off)
	if err != nil && err != io.EOF {
		return nil, pos, err
	}
	pos.end = off + int64(k)
	return buf[:k], pos, nil
}
