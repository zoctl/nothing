package node

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestRuncBundle(t *testing.T) {
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"--root", "/run/containerd/runc/k8s.io", "--log", "/b/log.json", "--log-format", "json", "create", "--bundle", "/b", "--pid-file", "/b/init.pid", "id"}, "/b"},
		{[]string{"run", "--bundle=/c", "id"}, "/c"},
		{[]string{"--root", "create", "kill", "--bundle", "/x", "id"}, ""},
		{[]string{"--root", "/r", "delete", "--force", "id"}, ""},
		{[]string{"state", "id"}, ""},
	} {
		if got := bundle(c.args); got != c.want {
			t.Errorf("bundle(%q) = %q, want %q", c.args, got, c.want)
		}
	}
}

func TestRaiseNofile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	in := `{"ociVersion":"1.1.0","process":{"args":["sh"],"rlimits":[{"type":"RLIMIT_NOFILE","hard":1024,"soft":1024},{"type":"RLIMIT_NPROC","hard":5,"soft":5}]},"root":{"path":"rootfs"}}`
	if err := os.WriteFile(p, []byte(in), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := raiseNofile(p, 1<<20); err != nil {
		t.Fatal(err)
	}
	var got struct {
		OCIVersion string `json:"ociVersion"`
		Process    struct {
			Args    []string `json:"args"`
			Rlimits []struct {
				Type       string
				Hard, Soft uint64
			} `json:"rlimits"`
		} `json:"process"`
		Root struct{ Path string } `json:"root"`
	}
	b, _ := os.ReadFile(p)
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.OCIVersion != "1.1.0" || got.Root.Path != "rootfs" || len(got.Process.Args) != 1 || len(got.Process.Rlimits) != 2 {
		t.Fatalf("lost fields: %s", b)
	}
	if r := got.Process.Rlimits[0]; r.Type != "RLIMIT_NOFILE" || r.Hard != 1<<20 || r.Soft != 1<<20 {
		t.Fatalf("nofile: %+v", r)
	}
	if r := got.Process.Rlimits[1]; r.Hard != 5 {
		t.Fatalf("nproc changed: %+v", r)
	}
	if st, _ := os.Stat(p); st.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", st.Mode())
	}
	// A spec without rlimits gets one.
	os.WriteFile(p, []byte(`{"process":{"args":["sh"]}}`), 0o600)
	if err := raiseNofile(p, 4096); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(p); string(b) != `{"process":{"args":["sh"],"rlimits":[{"type":"RLIMIT_NOFILE","hard":4096,"soft":4096}]}}` {
		t.Fatalf("added: %s", b)
	}
}
