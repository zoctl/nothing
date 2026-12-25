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
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

// maxFetch is the largest download a fetch takes.
var maxFetch int64 = 2 << 30

// syncFile puts a file's contents on the disk. Tests stand in for it.
var syncFile = (*os.File).Sync

// fetch downloads f into dir (f.To under it), checks its SHA-256, and
// unpacks tar, tar.gz and zip files when f.Unpack. Check cached files at
// runner preparation, not on each watch. A marker can survive a power cut
// that left the binary beside it cut short.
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
	kept := f.SHA256 != ""
	var archive string
	if f.Unpack {
		for _, ext := range []string{".tar.gz", ".tgz", ".tar", ".zip"} {
			if strings.HasSuffix(name, ext) {
				archive = ext
				break
			}
		}
	}
	if kept && cachedFetch(marker, dest, name, f.SHA256, archive != "") {
		return nil
	}
	// Invalidate the old marker before replacing even the first archive
	// member. A failed repair mustn't leave it for the next start.
	if err := os.Remove(marker); err == nil {
		if err := syncFetchDir(dest); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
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
	if kept {
		if got := hex.EncodeToString(sum.Sum(nil)); !strings.EqualFold(got, f.SHA256) {
			return fmt.Errorf("fetch %s: sha256 %s, want %s", f.URL, got, f.SHA256)
		}
	}
	var files fetchFiles
	if kept && archive != "" {
		files = make(fetchFiles)
	}
	switch archive {
	case ".tar.gz", ".tgz":
		err = unpack(tmp, func(r io.Reader) error {
			zr, err := gzip.NewReader(r)
			if err != nil {
				return err
			}
			return untar(zr, dest, files)
		})
	case ".tar":
		err = unpack(tmp, func(r io.Reader) error { return untar(r, dest, files) })
	case ".zip":
		var zr *zip.ReadCloser
		if zr, err = zip.OpenReader(tmp); err == nil {
			err = unzip(&zr.Reader, dest, files)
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
	if err != nil || !kept {
		return err
	}
	return files.publish(marker, tmp, f.SHA256)
}

// An archive's SHA-256 can't check the files left after unpacking. Its
// marker also records each member: a digest, "dir" or "link:<target>".
// Plain files keep the old one-line marker. A nil map skips recording.
type fetchFiles map[string]string

func (files fetchFiles) record(name, value string) {
	if files == nil {
		return
	}
	name = filepath.Clean(name)
	files[name] = value
	// Archives can omit the entries for parent directories. Their names
	// need syncing too, before we publish the marker.
	for d := filepath.Dir(name); d != "." && files[d] != "dir"; d = filepath.Dir(d) {
		files[d] = "dir"
	}
}

func cachedFetch(marker, dir, name, want string, archive bool) bool {
	m, err := openFile(marker)
	if err != nil {
		return false
	}
	defer m.Close()
	// The run can write here too. Bound the marker and never follow a
	// path from it outside the download directory.
	const limit = 16 << 20
	b, err := io.ReadAll(io.LimitReader(m, limit+1))
	if err != nil || len(b) > limit {
		return false
	}
	sum, manifest, _ := bytes.Cut(bytes.TrimSpace(b), []byte("\n"))
	if !strings.EqualFold(string(sum), want) {
		return false
	}
	if !archive {
		return len(manifest) == 0 && matchesFetchFile(filepath.Join(dir, name), want)
	}
	var files fetchFiles
	if json.Unmarshal(manifest, &files) != nil || files == nil {
		return false // includes old archive markers without a file list
	}
	// Parents sort before their children. Check each directory once,
	// without following links left in place of directories.
	for _, rel := range slices.Sorted(maps.Keys(files)) {
		if !filepath.IsLocal(rel) || rel != filepath.Clean(rel) {
			return false
		}
		if parent := filepath.Dir(rel); parent != "." && files[parent] != "dir" {
			return false
		}
		p, digest := filepath.Join(dir, rel), files[rel]
		switch {
		case digest == "dir":
			if st, err := os.Lstat(p); err != nil || !st.IsDir() {
				return false
			}
		case strings.HasPrefix(digest, "link:"):
			if target, err := os.Readlink(p); err != nil || "link:"+target != digest {
				return false
			}
		default:
			if !matchesFetchFile(p, digest) {
				return false
			}
		}
	}
	return true
}

func matchesFetchFile(p, want string) bool {
	f, err := openFile(p)
	if err != nil {
		return false
	}
	defer f.Close()
	sum := sha256.New()
	_, err = io.Copy(sum, f)
	return err == nil && strings.EqualFold(hex.EncodeToString(sum.Sum(nil)), want)
}

func syncFetchDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (files fetchFiles) publish(marker, tmp, digest string) error {
	dir := filepath.Dir(marker)
	for name, value := range files {
		if value == "dir" && name != "." {
			if err := syncFetchDir(filepath.Join(dir, name)); err != nil {
				return err
			}
		}
	}
	if err := syncFetchDir(dir); err != nil {
		return err
	}
	data := []byte(digest)
	if files != nil {
		b, err := json.Marshal(files)
		if err != nil {
			return err
		}
		data = append(append(data, '\n'), b...)
	}
	// Reuse the download's temporary name. A crash before the rename
	// leaves no marker, and the next fetch replaces the temporary file.
	f, err := createFresh(tmp, 0o644)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, marker); err != nil {
		return err
	}
	return syncFetchDir(dir)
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

func untar(r io.Reader, dir string, files fetchFiles) error {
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
			files.record(h.Name, "dir")
		case tar.TypeReg:
			if err := files.writeFrom(p, h.Name, tr, os.FileMode(h.Mode)&0o777); err != nil {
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
			files.record(h.Name, "link:"+h.Linkname)
		}
	}
}

func unzip(zr *zip.Reader, dir string, files fetchFiles) error {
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
			files.record(f.Name, "dir")
			continue
		}
		if !f.Mode().IsRegular() {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		err = files.writeFrom(p, f.Name, rc, f.Mode()&0o777)
		rc.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func (files fetchFiles) writeFrom(p, name string, r io.Reader, mode os.FileMode) error {
	if mode == 0 {
		mode = 0o644
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	f, err := createFresh(p, mode)
	if err != nil {
		return err
	}
	sum := sha256.New()
	if files != nil {
		r = io.TeeReader(r, sum)
	}
	if _, err := io.Copy(f, r); err != nil {
		f.Close()
		return err
	}
	if files != nil {
		files.record(name, hex.EncodeToString(sum.Sum(nil)))
		if err := syncFile(f); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}
