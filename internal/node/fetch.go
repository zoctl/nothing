package node

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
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

// fetch downloads f into dir (f.To under it), checks its SHA-256, and
// unpacks tar, tar.gz and zip files when f.Unpack. A file already there
// with the right SHA-256 isn't fetched again.
func fetch(ctx context.Context, hc *http.Client, dir string, f spec.Fetch) error {
	dest, err := inside(dir, f.To)
	if err != nil {
		return err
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
	var data []byte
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
		if data, err = io.ReadAll(io.LimitReader(resp.Body, maxFetch+1)); err != nil {
			return err
		}
		if int64(len(data)) > maxFetch {
			return fmt.Errorf("fetch %s: more than %d bytes", f.URL, maxFetch)
		}
	case "file":
		if data, err = os.ReadFile(u.Path); err != nil {
			return err
		}
	default:
		return fmt.Errorf("fetch %s: only http, https and file", f.URL)
	}
	if f.SHA256 != "" {
		sum := sha256.Sum256(data)
		if got := hex.EncodeToString(sum[:]); !strings.EqualFold(got, f.SHA256) {
			return fmt.Errorf("fetch %s: sha256 %s, want %s", f.URL, got, f.SHA256)
		}
	}
	err = nil
	switch {
	case f.Unpack && (strings.HasSuffix(name, ".tar.gz") || strings.HasSuffix(name, ".tgz")):
		var zr *gzip.Reader
		if zr, err = gzip.NewReader(bytes.NewReader(data)); err == nil {
			err = untar(zr, dest)
		}
	case f.Unpack && strings.HasSuffix(name, ".tar"):
		err = untar(bytes.NewReader(data), dest)
	case f.Unpack && strings.HasSuffix(name, ".zip"):
		err = unzip(data, dest)
	default:
		tmp := filepath.Join(dest, "."+name+".tmp")
		if err = os.WriteFile(tmp, data, 0o755); err == nil {
			err = os.Rename(tmp, filepath.Join(dest, name))
		}
	}
	if err == nil && f.SHA256 != "" {
		os.WriteFile(marker, []byte(f.SHA256), 0o644)
	}
	return err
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

func untar(r io.Reader, dir string) error {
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
			if err := writeFrom(p, tr, os.FileMode(h.Mode)&0o777); err != nil {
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

func unzip(data []byte, dir string) error {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return err
	}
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
		err = writeFrom(p, rc, f.Mode()&0o777)
		rc.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func writeFrom(p string, r io.Reader, mode os.FileMode) error {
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
	return f.Close()
}
