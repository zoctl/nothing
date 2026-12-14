package node

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/spec"
)

// The instance directory is the run's to write, and the agent is often
// root: a link the run leaves where the agent writes its own files is
// replaced, not written through to what it points at.
func TestAgentFilesReplaceLinks(t *testing.T) {
	dir := t.TempDir()
	victim := filepath.Join(t.TempDir(), "victim")
	plant := func(name string) string {
		t.Helper()
		if err := os.WriteFile(victim, []byte("mine"), 0o600); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, name)
		os.Remove(p)
		if err := os.Symlink(victim, p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	intact := func(what string) {
		t.Helper()
		if b, _ := os.ReadFile(victim); string(b) != "mine" {
			t.Errorf("%s wrote through a link: %q", what, b)
		}
	}

	p := plant(".nothing-x-main.env")
	if _, err := envFile(p, map[string]string{"A": "1"}); err != nil {
		t.Fatal(err)
	}
	intact("the env file")
	if b, _ := os.ReadFile(p); string(b) != "A=1\n" {
		t.Errorf("env file: %q", b)
	}

	p = plant(".uid")
	if err := writeFresh(p, []byte("7"), 0o600); err != nil {
		t.Fatal(err)
	}
	intact("writeFresh")
	if fi, err := os.Lstat(p); err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm() != 0o600 {
		t.Errorf("after writeFresh: %v, %v", fi, err)
	}

	// Outputs come from a file, not from whatever a link names.
	if err := os.WriteFile(victim, []byte("password=hunter2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	p = filepath.Join(dir, outputFile)
	if err := os.Symlink(victim, p); err != nil {
		t.Fatal(err)
	}
	if out, err := readOutputs(p); err == nil || out != nil {
		t.Errorf("outputs read through a link: %v, %v", out, err)
	}

	// A log directory swapped for a link is made again.
	logs := filepath.Join(dir, ".logs")
	elsewhere := t.TempDir()
	if err := os.Symlink(elsewhere, logs); err != nil {
		t.Fatal(err)
	}
	if err := ownDir(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Lstat(logs); err != nil || !fi.IsDir() {
		t.Errorf("after ownDir: %v, %v", fi, err)
	}
}

// A file rendered again after the run swapped its directory for a link
// isn't written where the link leads.
func TestRenderDoesntFollowLinks(t *testing.T) {
	f := newFakeAPI()
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: json.RawMessage(`{"data":{"level":"info"}}`)})
	a, _ := startAgent(t, f)
	victim := t.TempDir()
	f.put(instance("svc-1", `
  run: {exec: "sh -c 'mv conf was; ln -s `+victim+` conf; echo swapped; sleep 60'"}
  files: [{path: conf/level, content: "${config.app.level}\n"}]
  stop: {timeout: 1s}
  # service
`))
	waitFor(t, "the swap", func() bool { return strings.Contains(readLog(t, a, "svc-1", "main"), "swapped") })
	f.put(&spec.Object{Meta: spec.Meta{Kind: spec.KindConfig, Name: "app"}, Spec: json.RawMessage(`{"data":{"level":"debug"}}`)})
	waitFor(t, "the refusal", func() bool {
		return strings.Contains(f.get("svc-1").Message, "link")
	})
	if es, _ := os.ReadDir(victim); len(es) > 0 {
		t.Fatalf("rendered through the link: %s", es[0].Name())
	}
}
