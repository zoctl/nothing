package main

import (
	"context"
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
	"syscall"
	"time"
)

const artifactUsage = `nothing artifact put -dir DIR [-mirror DIR] [-sha256 HEX] FILE
  nothing artifact get -dir DIR HEX NEW
  nothing artifact ls -dir DIR
  nothing artifact gc -dir DIR -older D [-apply]`

const artifactPrefix = "nothing-artifact-v1-"

var artifactDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)

func artifact(ctx context.Context, out io.Writer, args []string) error {
	usageErr := errors.New("usage: " + artifactUsage)
	if len(args) == 0 {
		return usageErr
	}
	op := args[0]
	fs := flag.NewFlagSet("artifact", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dir := fs.String("dir", "", "")
	var want, mirror string
	var older time.Duration
	var apply bool
	switch op {
	case "put":
		fs.Func("mirror", "", func(s string) error {
			if mirror != "" || s == "" || filepath.Clean(s) != s {
				return errors.New("expected one mirror directory")
			}
			mirror = s
			return nil
		})
		fs.Func("sha256", "", func(s string) error {
			if want != "" || !artifactDigest.MatchString(s) {
				return errors.New("expected one lowercase SHA-256 digest")
			}
			want = s
			return nil
		})
	case "get", "ls":
	case "gc":
		fs.DurationVar(&older, "older", 0, "")
		fs.BoolVar(&apply, "apply", false, "")
	default:
		return usageErr
	}
	if fs.Parse(args[1:]) != nil || *dir == "" || filepath.Clean(*dir) != *dir {
		return usageErr
	}
	if op == "put" && fs.NArg() != 1 ||
		op == "get" && (fs.NArg() != 2 || !artifactDigest.MatchString(fs.Arg(0))) ||
		op == "ls" && fs.NArg() != 0 ||
		op == "gc" && (fs.NArg() != 0 || older <= 0) {
		return usageErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	d, err := lockPrivateDir(*dir, "artifact")
	if err != nil {
		return err
	}
	defer d.Close()
	switch op {
	case "put":
		var m *os.File
		if mirror != "" {
			m, err = lockArtifactMirror(d, mirror)
			if err != nil {
				return err
			}
			defer m.Close()
		}
		sum, err := copyArtifact(ctx, fs.Arg(0), d, "", want)
		if err != nil {
			return err
		}
		if m != nil {
			if err := mirrorArtifact(ctx, d, m, sum); err != nil {
				return fmt.Errorf("artifact mirror: %w", err)
			}
		}
		_, err = fmt.Fprintln(out, sum)
		return err
	case "get":
		sum, dst := fs.Arg(0), fs.Arg(1)
		if dst == "" || filepath.Clean(dst) != dst {
			return usageErr
		}
		parent, err := os.OpenFile(filepath.Dir(dst), os.O_RDONLY|syscall.O_DIRECTORY, 0)
		if err != nil {
			return err
		}
		defer parent.Close()
		store, err := d.Stat()
		if err != nil {
			return err
		}
		if p, err := parent.Stat(); err != nil || !p.IsDir() || os.SameFile(store, p) {
			return errors.New("get needs a destination outside the store")
		}
		_, err = copyArtifact(ctx, filepath.Join(*dir, artifactPrefix+sum), parent, dst, sum)
		return err
	default:
		return listArtifacts(ctx, out, d, older, apply)
	}
}

func lockArtifactMirror(store *os.File, path string) (*os.File, error) {
	local, err := store.Stat()
	if err != nil {
		return nil, err
	}
	other, err := privateDirInfo(path, "artifact mirror")
	if err != nil {
		return nil, err
	}
	if os.SameFile(local, other) {
		return nil, errors.New("artifact mirror must differ from the local store")
	}
	return lockPrivateDir(path, "artifact mirror")
}

func mirrorArtifact(ctx context.Context, store, mirror *os.File, sum string) error {
	name := artifactPrefix + sum
	// Don't silently replace a damaged persistent copy when refreshing retention.
	_, err := streamArtifact(ctx, filepath.Join(mirror.Name(), name), io.Discard, sum)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// Use the locked local copy, not a second read of the build output.
	_, err = copyArtifact(ctx, filepath.Join(store.Name(), name), mirror, "", sum)
	return err
}

func streamArtifact(ctx context.Context, src string, dst io.Writer, want string) (string, error) {
	st, err := os.Lstat(src)
	if err != nil {
		return "", err
	}
	if !st.Mode().IsRegular() {
		return "", errors.New("artifact source must be a regular file")
	}
	in, err := os.OpenFile(src, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer in.Close()
	if info, err := in.Stat(); err != nil || !os.SameFile(info, st) {
		return "", errors.New("artifact source changed while opening")
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(artifactReader{ctx, in}, st.Size()+1))
	if err == nil && n != st.Size() {
		err = errors.New("artifact source changed size")
	}
	sum := hex.EncodeToString(h.Sum(nil))
	if err == nil && want != "" && sum != want {
		err = errors.New("artifact SHA-256 mismatch")
	}
	return sum, err
}

// Stage a private copy beside its destination. A put can refresh the same
// digest's retention clock; a get must never overwrite a caller's file.
func copyArtifact(ctx context.Context, src string, dir *os.File, dst, want string) (string, error) {
	tmp, err := os.CreateTemp(dir.Name(), ".artifact-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp.Name())
	sum, err := streamArtifact(ctx, src, tmp, want)
	if err == nil {
		err = tmp.Sync()
	}
	if err := errors.Join(err, tmp.Close(), ctx.Err()); err != nil {
		return "", err
	}
	if dst == "" {
		dst = filepath.Join(dir.Name(), artifactPrefix+sum)
		if old, err := os.Lstat(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", err
		} else if err == nil && !old.Mode().IsRegular() {
			return "", errors.New("invalid artifact store entry")
		}
		err = os.Rename(tmp.Name(), dst)
	} else {
		err = os.Link(tmp.Name(), dst)
	}
	if err != nil {
		return "", err
	}
	return sum, dir.Sync()
}

type artifactReader struct {
	ctx  context.Context
	file *os.File
}

func (r artifactReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.file.Read(p)
}

func listArtifacts(ctx context.Context, out io.Writer, d *os.File, older time.Duration, apply bool) error {
	entries, err := os.ReadDir(d.Name())
	if err != nil {
		return err
	}
	cutoff := time.Now().Add(-older)
	var remove []string
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		sum, ok := strings.CutPrefix(e.Name(), artifactPrefix)
		if !ok || !artifactDigest.MatchString(sum) {
			continue
		}
		st, err := e.Info()
		if err != nil || !st.Mode().IsRegular() {
			return fmt.Errorf("invalid artifact entry %s", sum)
		}
		if older > 0 && !st.ModTime().Before(cutoff) {
			continue
		}
		if _, err := fmt.Fprintf(out, "%s\t%d\t%s\n", sum, st.Size(), st.ModTime().UTC().Format(time.RFC3339Nano)); err != nil {
			return err
		}
		if apply {
			remove = append(remove, e.Name())
		}
	}
	// Check the whole selection before removing any files.
	for _, name := range remove {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := syscall.Unlink(filepath.Join(d.Name(), name)); err != nil {
			return err
		}
	}
	if len(remove) > 0 {
		return d.Sync()
	}
	return nil
}
