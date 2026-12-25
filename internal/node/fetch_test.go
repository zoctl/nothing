package node

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

func tarOf(t *testing.T, hs ...tar.Header) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, h := range hs {
		body := ""
		if h.Typeflag == tar.TypeReg {
			body = "x"
			h.Size, h.Mode = 1, 0o644
		}
		if err := tw.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		tw.Write([]byte(body))
	}
	tw.Close()
	return buf.Bytes()
}

// Links that each stay inside on paper can still lead out together: d/a
// is d's parent, so d/a/b -> .. is the directory above.
func TestUntarCantLeaveThroughLinks(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "inst")
	os.Mkdir(dir, 0o755)
	data := tarOf(t,
		tar.Header{Name: "d/", Typeflag: tar.TypeDir, Mode: 0o755},
		tar.Header{Name: "d/a", Typeflag: tar.TypeSymlink, Linkname: ".."},
		tar.Header{Name: "d/a/b", Typeflag: tar.TypeSymlink, Linkname: ".."},
		tar.Header{Name: "d/a/b/evil", Typeflag: tar.TypeReg},
	)
	err := untar(bytes.NewReader(data), dir, nil)
	if _, serr := os.Stat(filepath.Join(root, "evil")); serr == nil {
		t.Fatal("the archive wrote outside its directory")
	}
	if err == nil || !strings.Contains(err.Error(), "link") {
		t.Fatalf("untar: %v", err)
	}
	// A file over a link replaces the link, not what it points at.
	os.WriteFile(filepath.Join(dir, "target"), []byte("keep"), 0o644)
	data = tarOf(t,
		tar.Header{Name: "l", Typeflag: tar.TypeSymlink, Linkname: "target"},
		tar.Header{Name: "l", Typeflag: tar.TypeReg},
	)
	if err := untar(bytes.NewReader(data), dir, nil); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "target")); string(b) != "keep" {
		t.Fatalf("wrote through the link: %q", b)
	}
}

// A download past the limit fails; it isn't installed cut short.
func TestFetchRefusesTooMuch(t *testing.T) {
	defer func(n int64) { maxFetch = n }(maxFetch)
	maxFetch = 8
	hc := &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("0123456789"))
	})}}
	dir := t.TempDir()
	err := fetch(context.Background(), hc, dir, spec.Fetch{URL: "http://example.com/app"})
	if err == nil || !strings.Contains(err.Error(), "more than") {
		t.Fatalf("fetch: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "app")); err == nil {
		t.Fatal("a cut download was installed")
	}
	maxFetch = 10
	if err := fetch(context.Background(), hc, dir, spec.Fetch{URL: "http://example.com/app"}); err != nil {
		t.Fatal(err)
	}
}

// The marker is what stops a second fetch, so the files are synced before
// it's written: a power cut between the two once left the marker beside a
// binary cut short. A sync that fails leaves no marker, and a fetch with
// no SHA-256 has none to keep true.
func TestFetchSyncsBeforeItsMarker(t *testing.T) {
	var tgz bytes.Buffer
	zw := gzip.NewWriter(&tgz)
	zw.Write(tarOf(t, tar.Header{Name: "bin/", Typeflag: tar.TypeDir}, tar.Header{Name: "bin/app", Typeflag: tar.TypeReg}))
	zw.Close()
	bodies := map[string][]byte{"/app": []byte("plain"), "/app.tar.gz": tgz.Bytes()}
	hc := &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(bodies[r.URL.Path])
	})}}
	sum := func(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }
	dir := t.TempDir()
	ctx := context.Background()

	defer func(f func(*os.File) error) { syncFile = f }(syncFile)
	var synced []string
	var fail error
	var marker string
	syncFile = func(f *os.File) error {
		if _, err := os.Stat(marker); err == nil {
			t.Errorf("%s was there before %s was synced", marker, f.Name())
		}
		synced = append(synced, filepath.Base(f.Name()))
		return fail
	}
	for _, c := range []struct {
		f      spec.Fetch
		marker string
		file   string // as it's named when it's synced
	}{
		{spec.Fetch{URL: "http://example.com/app.tar.gz", To: "a", Unpack: true, SHA256: sum(tgz.Bytes())}, "a/.app.tar.gz.sha256", "app"},
		{spec.Fetch{URL: "http://example.com/app", To: "b", SHA256: sum(bodies["/app"])}, "b/.app.sha256", ".app.tmp"},
	} {
		marker = filepath.Join(dir, c.marker)
		// A previous start left a marker, but the files didn't survive.
		if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(marker, []byte(c.f.SHA256), 0o644); err != nil {
			t.Fatal(err)
		}
		synced, fail = nil, errors.New("no disk")
		if err := fetch(ctx, hc, dir, c.f); !errors.Is(err, fail) {
			t.Fatalf("%s with a sync that fails: %v", c.f.URL, err)
		}
		if _, err := os.Stat(marker); err == nil {
			t.Fatalf("%s: a marker for files that weren't synced", c.f.URL)
		}
		synced, fail = nil, nil
		if err := fetch(ctx, hc, dir, c.f); err != nil {
			t.Fatal(err)
		}
		if len(synced) != 1 || synced[0] != c.file {
			t.Errorf("%s synced %v, want %s", c.f.URL, synced, c.file)
		}
		if _, err := os.Stat(marker); err != nil {
			t.Errorf("%s: no marker: %v", c.f.URL, err)
		}
	}
	synced = nil
	if err := fetch(ctx, hc, dir, spec.Fetch{URL: "http://example.com/app.tar.gz", To: "c", Unpack: true}); err != nil {
		t.Fatal(err)
	}
	if len(synced) > 0 {
		t.Errorf("a fetch with no marker synced %v", synced)
	}
}

// A fetch lands as a file, or unpacked from tar.gz and zip, with its
// SHA-256 checked, and nothing is left beside it.
func TestFetchFilesAndArchives(t *testing.T) {
	var tgz bytes.Buffer
	zw := gzip.NewWriter(&tgz)
	zw.Write(tarOf(t, tar.Header{Name: "bin/", Typeflag: tar.TypeDir}, tar.Header{Name: "bin/app", Typeflag: tar.TypeReg}))
	zw.Close()
	var zipped bytes.Buffer
	w := zip.NewWriter(&zipped)
	fw, _ := w.Create("lib/app.txt")
	fw.Write([]byte("zip"))
	w.Close()
	bodies := map[string][]byte{"/app": []byte("plain"), "/app.tar.gz": tgz.Bytes(), "/app.zip": zipped.Bytes()}
	gets := 0
	hc := &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets++
		w.Write(bodies[r.URL.Path])
	})}}
	sum := func(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }
	dir := t.TempDir()
	ctx := context.Background()
	plain := spec.Fetch{URL: "http://example.com/app", SHA256: sum(bodies["/app"])}
	for _, f := range []spec.Fetch{plain,
		{URL: "http://example.com/app.tar.gz", To: "a", Unpack: true, SHA256: sum(tgz.Bytes())},
		{URL: "http://example.com/app.zip", To: "b", Unpack: true}} {
		if err := fetch(ctx, hc, dir, f); err != nil {
			t.Fatalf("%s: %v", f.URL, err)
		}
	}
	for name, want := range map[string]string{"app": "plain", "a/bin/app": "x", "b/lib/app.txt": "zip"} {
		if b, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(b) != want {
			t.Errorf("%s: %q, %v", name, b, err)
		}
	}
	if fi, err := os.Stat(filepath.Join(dir, "app")); err != nil || fi.Mode().Perm()&0o100 == 0 {
		t.Errorf("app can't be run: %v, %v", fi, err)
	}
	filepath.Walk(dir, func(p string, _ os.FileInfo, _ error) error {
		if strings.HasSuffix(p, ".tmp") {
			t.Errorf("%s left behind", p)
		}
		return nil
	})
	// The same file again isn't fetched again.
	before := gets
	if err := fetch(ctx, hc, dir, plain); err != nil || gets != before {
		t.Errorf("fetched again: %v, %d requests", err, gets-before)
	}
	// Another file under its name is refused and not installed.
	bad := spec.Fetch{URL: "http://example.com/app", As: "other", SHA256: sum([]byte("something else"))}
	if err := fetch(ctx, hc, dir, bad); err == nil || !strings.Contains(err.Error(), "sha256") {
		t.Errorf("a wrong sha256: %v", err)
	}
	if es, _ := filepath.Glob(filepath.Join(dir, "*other*")); len(es) > 0 {
		t.Errorf("a wrong download stayed: %v", es)
	}
	// A link the run left where the fetch goes isn't followed.
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, filepath.Join(dir, "out")); err != nil {
		t.Fatal(err)
	}
	if err := fetch(ctx, hc, dir, spec.Fetch{URL: "http://example.com/app", To: "out"}); err != nil {
		t.Fatal(err)
	}
	if es, _ := os.ReadDir(elsewhere); len(es) > 0 {
		t.Errorf("fetched through a link: %s", es[0].Name())
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "out", "app")); string(b) != "plain" {
		t.Errorf("out/app: %q", b)
	}
}

func TestFetchRepairsCache(t *testing.T) {
	var zipped bytes.Buffer
	zw := zip.NewWriter(&zipped)
	entry, err := zw.Create("bin/app")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entry.Write([]byte("zip")); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		body       []byte
		path, want string
	}{
		{"app", []byte("plain"), "app", "plain"},
		{"app.tar", tarOf(t, tar.Header{Name: "bin/app", Typeflag: tar.TypeReg}), "bin/app", "x"},
		{"app.zip", zipped.Bytes(), "bin/app", "zip"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			p := filepath.Join(dir, tc.path)
			marker := filepath.Join(dir, "."+tc.name+".sha256")
			f := spec.Fetch{URL: "https://example.com/" + tc.name, SHA256: fmt.Sprintf("%x", sha256.Sum256(tc.body)), Unpack: tc.name != "app"}
			gets := 0
			body := tc.body
			hc := &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				gets++
				w.Write(body)
			})}}
			check := func(wantGets int) {
				t.Helper()
				if err := fetch(t.Context(), hc, dir, f); err != nil {
					t.Fatal(err)
				}
				if b, err := os.ReadFile(p); err != nil || string(b) != tc.want || gets != wantGets {
					t.Fatalf("%q, %v, %d downloads; want %q, %d downloads", b, err, gets, tc.want, wantGets)
				}
			}
			check(1)
			check(1)
			if err := os.Truncate(p, 0); err != nil {
				t.Fatal(err)
			}
			body = []byte("wrong download")
			if err := fetch(t.Context(), hc, dir, f); err == nil || !strings.Contains(err.Error(), "sha256") {
				t.Fatalf("bad source after truncation: %v", err)
			}
			if _, err := os.Lstat(marker); !os.IsNotExist(err) {
				t.Fatalf("marker after failed repair: %v", err)
			}
			body = tc.body
			check(3)
			if err := os.WriteFile(p, make([]byte, len(tc.want)), 0o644); err != nil {
				t.Fatal(err)
			}
			check(4)
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
			check(5)
			check(5)
		})
	}
}

// Start a second agent with the same instance UID and data directory.
// The marker survived but the executable didn't.
func TestFetchRepairsOnAgentRestart(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(t.TempDir(), "app")
	body := []byte("#!/bin/sh\necho restored\nexec sleep 30\n")
	if err := os.WriteFile(src, body, 0o644); err != nil {
		t.Fatal(err)
	}
	api := newFakeAPI()
	api.put(instance("app-1", fmt.Sprintf(`
  run:
    exec: ./local/app
    fetch: [{url: "file://%s", to: local, sha256: "%x"}]
  # service
`, src, sha256.Sum256(body))))
	app := filepath.Join(dir, "instances", "app-1", "local", "app")
	for i, name := range []string{"start", "restart"} {
		t.Run(name, func(t *testing.T) {
			a, _ := startAgentWith(t, api, func(c *Config) { c.DataDir = dir })
			waitFor(t, name, func() bool {
				return strings.Count(readLog(t, a, "app-1", "main"), "restored") == i+1
			})
		})
		if name == "start" {
			if _, err := os.Stat(filepath.Join(filepath.Dir(app), ".app.sha256")); err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(app, 0); err != nil {
				t.Fatal(err)
			}
		}
	}
	if b, err := os.ReadFile(app); err != nil || !bytes.Equal(b, body) {
		t.Fatalf("after restart: %q, %v", b, err)
	}
}
