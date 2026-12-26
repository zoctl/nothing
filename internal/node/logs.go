package node

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// rotator is a log file that moves to <name>.1 when it passes max bytes.
type rotator struct {
	mu       sync.Mutex
	path     string
	max      int64
	f        *os.File // nil after a failed rotation, until the file can be made again
	size     int64
	done     bool
	root     *os.Root // only for a transferable run, whose parent directory is writable by the run
	identity logIdentity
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

type logIdentity struct{ Device, Inode uint64 }

func logDirID(fi os.FileInfo) logIdentity {
	st := fi.Sys().(*syscall.Stat_t)
	return logIdentity{uint64(st.Dev), uint64(st.Ino)}
}

func checkLogDir(dir string, want logIdentity) error {
	fi, err := os.Lstat(filepath.Join(dir, ".logs"))
	if err != nil || !fi.IsDir() || logDirID(fi) != want {
		return errors.New("log directory changed")
	}
	return nil
}

// The run can rename .logs. Pin the directory before looking up any file.
func openLogDir(p string) (*os.Root, os.FileInfo, error) {
	before, err := os.Lstat(p)
	if err != nil || !before.IsDir() {
		return nil, nil, errors.New("missing log directory")
	}
	root, err := os.OpenRoot(p)
	if err != nil {
		return nil, nil, err
	}
	fi, err := root.Stat(".")
	if err != nil || !os.SameFile(before, fi) {
		root.Close()
		return nil, nil, errors.New("log directory changed")
	}
	return root, fi, nil
}

// Require the same private directory on both sides of exec.
func handoffLog(dir string, max int64, want *logIdentity) (*rotator, error) {
	root, fi, err := openLogDir(filepath.Join(dir, ".logs"))
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			root.Close()
		}
	}()
	if fi.Mode().Perm() != 0700 || int(fi.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
		return nil, errors.New("expected supervisor-owned private log directory")
	}
	id := logDirID(fi)
	if want != nil && id != *want {
		return nil, errors.New("log directory changed")
	}
	const name = "main.log"
	flags := os.O_APPEND | os.O_WRONLY | syscall.O_NOFOLLOW
	if old, err := root.Lstat(name); errors.Is(err, os.ErrNotExist) && want == nil {
		flags |= os.O_CREATE | os.O_EXCL
	} else if err != nil || !old.Mode().IsRegular() || old.Sys().(*syscall.Stat_t).Nlink != 1 {
		return nil, errors.New("expected a regular private log")
	}
	f, err := root.OpenFile(name, flags, 0640)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	ok = true
	return &rotator{root: root, identity: id, path: name, max: max, f: f, size: info.Size()}, nil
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
		if r.root != nil {
			r.root.Rename(r.path, r.path+".1")
		} else {
			os.Rename(r.path, r.path+".1")
		}
	}
	if r.f == nil {
		var f *os.File
		var err error
		if r.root != nil {
			f, err = r.root.OpenFile(r.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0640)
		} else {
			f, err = os.OpenFile(r.path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
		}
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
	if r.root != nil {
		r.root.Close()
		r.root = nil
	}
	if r.f == nil {
		return nil
	}
	err := r.f.Close()
	r.f = nil
	return err
}

// One request keeps the directory and current file open from the initial
// tail through follow. Rotation may happen while the tail is being sent.
type logReader struct {
	root *os.Root
	name string
	f    *os.File
}

func openLog(path string) (*logReader, error) {
	root, _, err := openLogDir(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	l := &logReader{root: root, name: filepath.Base(path)}
	l.f, err = l.open(l.name)
	if err != nil {
		root.Close()
		return nil, err
	}
	return l, nil
}

func (l *logReader) close() {
	l.f.Close()
	l.root.Close()
}

func (l *logReader) open(name string) (*os.File, error) {
	before, err := l.root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() || before.Sys().(*syscall.Stat_t).Nlink != 1 {
		return nil, errors.New("expected a regular log")
	}
	// Don't block if a FIFO replaced the file between Lstat and open.
	f, err := l.root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() || !os.SameFile(before, st) || st.Sys().(*syscall.Stat_t).Nlink != 1 {
		f.Close()
		return nil, errors.New("log changed during open")
	}
	return f, nil
}

// A rotation since the tail can put the file just read under .1.
func (l *logReader) previous(cur os.FileInfo) *os.File {
	f, err := l.open(l.name + ".1")
	if err != nil {
		return nil
	}
	if st, err := f.Stat(); err != nil || os.SameFile(cur, st) {
		f.Close()
		return nil
	}
	return f
}

// logPos is where a read of the log ended, for follow to go on from.
type logPos struct {
	fi  os.FileInfo
	end int64
}

// tail returns up to n bytes from the end of the log, reaching into the
// rotated file when the current one is short.
func (l *logReader) tail(n int64) ([]byte, logPos, error) {
	cur, pos, err := lastBytes(l.f, n)
	if err != nil {
		return nil, pos, err
	}
	if int64(len(cur)) < n {
		if f := l.previous(pos.fi); f != nil {
			defer f.Close()
			if old, _, err := lastBytes(f, n-int64(len(cur))); err == nil {
				cur = append(old, cur...)
			}
		}
	}
	return cur, pos, nil
}

// tailLines returns the last n lines of the log, reaching into the
// rotated file when the current one has fewer; a last line without its
// newline counts.
func (l *logReader) tailLines(n int) ([]byte, logPos, error) {
	cur, got, pos, err := lastLines(l.f, n)
	if err != nil {
		return nil, pos, err
	}
	if got < n {
		if f := l.previous(pos.fi); f != nil {
			defer f.Close()
			if old, _, _, err := lastLines(f, n-got); err == nil {
				cur = append(old, cur...)
			}
		}
	}
	return cur, pos, nil
}

// tailChunk is how much lastLines reads first; each read after it is
// twice the one before, up to 1 MiB.
var tailChunk = int64(32 << 10)

var newline = []byte{'\n'}

// lastLines reads backwards until it has n lines, and says how many it found.
func lastLines(f *os.File, n int) ([]byte, int, logPos, error) {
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

func lastBytes(f *os.File, n int64) ([]byte, logPos, error) {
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
