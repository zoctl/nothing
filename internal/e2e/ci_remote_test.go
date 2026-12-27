package e2e

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

// Keep this test offline. ci-remote-check exercises the real TLS connection,
// sandbox and action cache on the deployed Services.
func TestRemoteBuildServices(t *testing.T) {
	data, err := os.ReadFile("../../examples/ci-executor.yaml")
	if err != nil {
		t.Fatal(err)
	}
	objects, err := spec.ParseYAML(data)
	if err != nil || len(objects) != 3 {
		t.Fatalf("executor: %v", err)
	}
	for i, o := range objects {
		s, err := spec.Decode[spec.ServiceSpec, spec.ServiceStatus](o)
		if err != nil {
			t.Fatal(err)
		}
		r := s.Spec.Run
		node, user, cmd := "build1", "ev-server", "serve"
		required := []string{"-users=/var/lib/ev-build/users", "-tls-client-ca=/var/lib/ev-build/clients.pem", "-tls-key=/var/lib/ev-build/server.key", "-tls-cert=/var/lib/ev-build/server.pem"}
		if i != 0 {
			user, cmd = "ev-worker", "worker"
			lane := "build"
			if i == 2 {
				node, lane = "build2", "test"
			}
			required = []string{"-platform=lane=" + lane, "-ca=/var/lib/ev-build/server.pem", "-cert=/var/lib/ev-build/worker.pem", "-key=/var/lib/ev-build/worker.key", "grpcs://192.168.10.10:8980"}
		}
		if s.Spec.Placement.Nodes["name"] != node || r.User != user || r.Exec != "/usr/local/bin/everything "+cmd {
			t.Fatalf("unexpected placement or command for %s", o.Name)
		}
		for _, arg := range required {
			if !slices.Contains(r.Args, arg) {
				t.Errorf("%s missing %s", o.Name, arg)
			}
		}
		for _, arg := range r.Args {
			if strings.HasPrefix(arg, "-open") || strings.HasPrefix(arg, "-sandbox") || strings.HasPrefix(arg, "-system") {
				t.Errorf("%s unsafe option %s", o.Name, arg)
			}
		}
	}
}

func TestRemoteBuildWorkflow(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("Git fixture requires non-root")
	}
	repo, good, bad, other := buildRepo(t)
	dir := t.TempDir()
	// This client checks the actual checkout and refuses a cache-only build.
	client := `#!/bin/sh
set -eu
test "$#" = 4 && test "$2" = -remote-exec && test "$3" = grpcs://192.168.10.10:8980 || exit 1
test "$EVERYTHING_REMOTE_KEY" = /var/lib/ev-build/client.key
test "$EVERYTHING_REMOTE_CA" = /var/lib/ev-build/server.pem
test "$EVERYTHING_REMOTE_CERT" = /var/lib/ev-build/client.pem
test "$(git rev-parse HEAD)" = "$REF"
echo "$1 $4" >>"$TRACE"
case "$1 $4" in
 'build //:app') cp message app;;
 'test //...') grep -qx 'echo good' app;;
 *) exit 1;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "everything"), []byte(client), 0700); err != nil {
		t.Fatal(err)
	}
	w := buildWorkflowExample(t, "ci-remote.yaml", false)
	j := w.Spec.Jobs["verify"]
	if j.Run.User != "ev-client" {
		t.Fatal("wrong client identity")
	}
	j.Run.User = ""
	j.Run.Env["REPO"] = repo
	j.Run.Env["TRACE"] = filepath.Join(dir, "calls")
	j.Run.Env["PATH"] = dir + ":/usr/bin:/bin:/usr/sbin:/sbin"
	j.Run.Args[0] = strings.ReplaceAll(j.Run.Args[0], "/usr/local/bin/everything", "everything")
	w.Spec.Jobs["verify"] = j
	c := newCluster(t, 1, "build1")
	c.apply("kind: Workflow\nname: ci-remote\nspec: " + string(w.SpecJSON()))
	for _, ref := range []string{good, bad, other, "main"} {
		name := c.startRun("ci-remote", map[string]string{"ref": ref})
		r := c.runEnds(name, 20*time.Second)
		got := r.Status.Jobs["verify"].Outputs["commit"]
		if ref == good {
			if got != ref || r.Status.Phase != spec.RunSucceeded {
				t.Fatalf("build: %+v", r.Status)
			}
		} else if got != "" || r.Status.Phase != spec.RunFailed {
			t.Fatalf("didn't reject %s: %+v", ref, r.Status)
		}
	}
	if b, err := os.ReadFile(j.Run.Env["TRACE"]); err != nil || string(b) != strings.Repeat("build //:app\ntest //...\n", 2) {
		t.Fatalf("expected only two checkouts to reach the executor: %q %v", b, err)
	}
}
