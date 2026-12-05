package node

import (
	"archive/tar"
	"bytes"
	"context"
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
	err := untar(bytes.NewReader(data), dir)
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
	if err := untar(bytes.NewReader(data), dir); err != nil {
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
