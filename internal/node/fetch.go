package node

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// maxFetch is the largest download a fetch takes.
var maxFetch int64 = 2 << 30

// syncFile puts a file's contents on the disk. Tests stand in for it.
var syncFile = (*os.File).Sync

// fetch downloads f into dir (f.To under it), checks its SHA-256, and
// unpacks tar, tar.gz and zip files when f.Unpack. A file already there
// with the right SHA-256 isn't fetched again: a marker beside it says so,
// and what it stands for is synced to the disk before the marker is
// written. Without that a power cut left the marker beside a binary cut
// short, which no later start fetched again. The download goes to a file
// beside where it ends up, never into memory: it may be as large as
// maxFetch.
func fetch(ctx context.Context, hc *http.Client, dir string, f spec.Fetch) error {
	dest, err := inside(dir, f.To)
	if err != nil {
		return err
	}
	if dest != dir {
		// The run may have left a link where to was.
		if err := noLinks(dir, dest); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return err
	}
	u, err := url.Parse(f.URL)
	if err != nil {
		return err
	}
	name := path.Base(u.Path)
	if f.As != "" {
		name = f.As
	}
	if name == "" || name == "/" || name == "." || name == ".." {
		name = "download"
	}
	marker := filepath.Join(dest, "."+name+".sha256")
	if f.SHA256 != "" {
		if b, err := os.ReadFile(marker); err == nil && strings.EqualFold(strings.TrimSpace(string(b)), f.SHA256) {
			return nil
		}
	}
	var src io.Reader
	switch u.Scheme {
	case "http", "https":
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.URL, nil)
		if err != nil {
			return err
		}
		resp, err := hc.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("fetch %s: %s", f.URL, resp.Status)
		}
		src = io.LimitReader(resp.Body, maxFetch+1)
	case "file":
		local, err := os.Open(u.Path)
		if err != nil {
			return err
		}
		defer local.Close()
		src = local
	default:
		return fmt.Errorf("fetch %s: only http, https and file", f.URL)
	}
	tmp := filepath.Join(dest, "."+name+".tmp")
	out, err := createFresh(tmp, 0o755)
	if err != nil {
		return err
	}
	defer os.Remove(tmp) // gone already once it has its name
	sum := sha256.New()
	n, err := io.Copy(io.MultiWriter(out, sum), src)
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("fetch %s: %w", f.URL, err)
	}
	if u.Scheme != "file" && n > maxFetch {
		return fmt.Errorf("fetch %s: more than %d bytes", f.URL, maxFetch)
	}
	if f.SHA256 != "" {
		if got := hex.EncodeToString(sum.Sum(nil)); !strings.EqualFold(got, f.SHA256) {
			return fmt.Errorf("fetch %s: sha256 %s, want %s", f.URL, got, f.SHA256)
		}
	}
	// Only a fetch with a marker is kept across starts, so only that one
	// pays for the syncs.
	kept := f.SHA256 != ""
	switch {
	case f.Unpack && (strings.HasSuffix(name, ".tar.gz") || strings.HasSuffix(name, ".tgz")):
		err = unpack(tmp, func(r io.Reader) error {
			zr, err := gzip.NewReader(r)
			if err != nil {
				return err
			}
			return untar(zr, dest, kept)
		})
	case f.Unpack && strings.HasSuffix(name, ".tar"):
		err = unpack(tmp, func(r io.Reader) error { return untar(r, dest, kept) })
	case f.Unpack && strings.HasSuffix(name, ".zip"):
		var zr *zip.ReadCloser
		if zr, err = zip.OpenReader(tmp); err == nil {
			err = unzip(&zr.Reader, dest, kept)
			zr.Close()
		}
	default:
		if kept {
			var a *os.File
			if a, err = os.Open(tmp); err == nil {
				err = syncFile(a)
				a.Close()
			}
		}
		if err == nil {
			err = os.Rename(tmp, filepath.Join(dest, name))
		}
	}
	if err == nil && kept {
		// The names too, where the filesystem takes a sync of a directory.
		if d, derr := os.Open(dest); derr == nil {
			d.Sync()
			d.Close()
		}
		writeFresh(marker, []byte(f.SHA256), 0o644)
	}
	return err
}

// unpack gives the archive at path to f.
func unpack(path string, f func(io.Reader) error) error {
	a, err := os.Open(path)
	if err != nil {
		return err
	}
	defer a.Close()
	return f(bufio.NewReader(a))
}

// inside joins rel to root and refuses anything that leaves root.
func inside(root, rel string) (string, error) {
	if filepath.IsAbs(rel) {
		return "", fmt.Errorf("%q must be relative to the instance directory", rel)
	}
	p := filepath.Join(root, rel)
	r, err := filepath.Rel(root, p)
	if err != nil || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%q leaves the instance directory", rel)
	}
	return p, nil
}

// noLinks refuses p when a directory between dir and it is a symbolic
// link, and takes away a link at p itself: an archive's links each stay
// inside on paper, and a later entry written through two of them wouldn't.
func noLinks(dir, p string) error {
	rel, err := filepath.Rel(dir, p)
	if err != nil {
		return err
	}
	parts := strings.Split(rel, string(filepath.Separator))
	cur := dir
	for i, part := range parts {
		cur = filepath.Join(cur, part)
		fi, err := os.Lstat(cur)
		if err != nil {
			return nil // nothing there yet, so nothing below it either
		}
		if fi.Mode()&os.ModeSymlink == 0 {
			continue
		}
		if i < len(parts)-1 {
			return fmt.Errorf("%s goes through the link %s", rel, filepath.Join(parts[:i+1]...))
		}
		return os.Remove(cur)
	}
	return nil
}

// untar unpacks r into dir, syncing each file when sync.
func untar(r io.Reader, dir string, sync bool) error {
	tr := tar.NewReader(bufio.NewReader(r))
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		p, err := inside(dir, h.Name)
		if err != nil {
			return err
		}
		if p != dir {
			if err := noLinks(dir, p); err != nil {
				return err
			}
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(p, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := writeFrom(p, tr, os.FileMode(h.Mode)&0o777, sync); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if _, err := inside(dir, filepath.Join(filepath.Dir(h.Name), h.Linkname)); err != nil || filepath.IsAbs(h.Linkname) {
				return fmt.Errorf("symlink %s leaves the directory", h.Name)
			}
			os.MkdirAll(filepath.Dir(p), 0o755)
			os.Remove(p)
			if err := os.Symlink(h.Linkname, p); err != nil {
				return err
			}
		}
	}
}

func unzip(zr *zip.Reader, dir string, sync bool) error {
	for _, f := range zr.File {
		p, err := inside(dir, f.Name)
		if err != nil {
			return err
		}
		if p != dir {
			if err := noLinks(dir, p); err != nil {
				return err
			}
		}
		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(p, 0o755); err != nil {
				return err
			}
			continue
		}
		if !f.Mode().IsRegular() {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		err = writeFrom(p, rc, f.Mode()&0o777, sync)
		rc.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func writeFrom(p string, r io.Reader, mode os.FileMode, sync bool) error {
	if mode == 0 {
		mode = 0o644
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		f.Close()
		return err
	}
	if sync {
		if err := syncFile(f); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}
