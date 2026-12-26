package web

import (
	"bytes"
	"context"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestBrowser runs the embedded console against local synthetic responses.
// Use a file and a fresh profile, never an operator session or a TCP listener.
func TestBrowser(t *testing.T) {
	chrome := os.Getenv("NOTHING_TEST_CHROME")
	if chrome == "" {
		t.Skip("set NOTHING_TEST_CHROME to Chrome or Chromium")
	}
	dir := t.TempDir()
	for _, name := range []string{"index.html", "style.css", "app.js", "browser.js"} {
		var data []byte
		var err error
		if name == "browser.js" {
			data, err = os.ReadFile("testdata/browser.js")
		} else {
			data, err = assets.ReadFile(name)
		}
		if err != nil {
			t.Fatal(err)
		}
		if name == "index.html" {
			data = bytes.Replace(data, []byte("<head>"), []byte(`<head>
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'none'">
<script src="browser.js"></script>`), 1)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	page := url.URL{Scheme: "file", Path: filepath.Join(dir, "index.html")}
	for _, size := range []string{"1280,900", "390,844"} {
		t.Run(size, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, chrome, "--headless", "--disable-background-networking", "--no-first-run",
				"--user-data-dir="+t.TempDir(), "--window-size="+size, "--virtual-time-budget=4500", "--dump-dom", page.String())
			out, err := cmd.Output()
			if err != nil {
				if e, ok := err.(*exec.ExitError); ok {
					t.Logf("%s", e.Stderr)
				}
				t.Fatal(err)
			}
			if !bytes.Contains(out, []byte(`<title>PASS</title>`)) {
				t.Fatalf("console smoke test: %s", out[:min(len(out), 1200)])
			}
		})
	}
}
