package e2e

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func buildWorkflowExample(t *testing.T, file string, mirrored bool) *spec.Typed[spec.WorkflowSpec, spec.WorkflowStatus] {
	t.Helper()
	data, err := os.ReadFile("../../examples/" + file)
	if err != nil {
		t.Fatal(err)
	}
	if mirrored {
		data = bytes.Replace(data, []byte("# -mirror,"), []byte("-mirror,"), 1)
	}
	objects, err := spec.ParseYAML(data)
	if err != nil {
		t.Fatal(err)
	}
	w, err := spec.Decode[spec.WorkflowSpec, spec.WorkflowStatus](objects[0])
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestBuildWorkflowArchive(t *testing.T) {
	for _, mirrored := range []bool{false, true} {
		w := buildWorkflowExample(t, "ci.yaml", mirrored)
		run := w.Spec.Jobs["archive"].Run
		want := []string{"artifact", "put", "-dir", "/var/lib/app-artifacts"}
		if mirrored {
			want = append(want, "-mirror", "/mnt/ci/app-artifacts")
		}
		want = append(want, "-sha256", "${jobs.package.outputs.sha256}", "${workspace}/app.zgap")
		if run.Exec != "nothing" || !slices.Equal(run.Args, want) {
			t.Fatalf("mirrored=%t: unexpected archive command: %s %q", mirrored, run.Exec, run.Args)
		}
	}
}

const buildProgram = "#!/bin/sh\necho good\n"

func buildRepo(t *testing.T) (repo, good, bad, other string) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Fatal("run the build fixture as a non-root user")
	}
	repo = t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		flags := []string{"-c", "core.hooksPath=" + os.DevNull, "-c", "user.name=test", "-c", "user.email=test@example.com"}
		cmd := exec.CommandContext(t.Context(), "git", append(flags, args...)...)
		cmd.Dir = repo
		cmd.Env = []string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_ALLOW_PROTOCOL="}
		b, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v: %s", args[0], err, b)
		}
		return strings.TrimSpace(string(b))
	}
	git("init", "-q", "--template=", "-b", "main")
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("everything.hcl", "")
	write("BUILD.hcl", `genrule "app" {
  srcs = ["message"]
  outs = ["app"]
  cmd = "cp message app"
}
test "check" {
  srcs = [":app"]
  cmd = "grep -qx 'echo good' app"
}
`)
	write("zgap.yaml", `zgap: 1
name: app
version: 1.0.0
vars: {DIR: /opt/app}
components:
  - name: app
    files:
      - from: .everything/out/app
        to: ${DIR}/app
        mode: "0755"
`)
	write("message", buildProgram)
	git("add", ".")
	git("commit", "-qm", "passing")
	good = git("rev-parse", "HEAD")
	write("message", "bad\n")
	git("commit", "-qam", "failing branch tip")
	bad = git("rev-parse", "HEAD")
	git("checkout", "-qb", "other")
	git("commit", "-q", "--allow-empty", "-m", "not on main")
	other = git("rev-parse", "HEAD")
	return repo, good, bad, other
}

func TestBuildWorkflowDistributed(t *testing.T) {
	w := buildWorkflowExample(t, "ci-distributed.yaml", false)
	jobs := w.Spec.Jobs
	if w.Spec.Workspace || len(jobs["build"].Needs)+len(jobs["test"].Needs) != 0 ||
		!slices.Equal(jobs["join"].Needs, []string{"build", "test"}) {
		t.Fatal("want independent build and test jobs followed by join")
	}
	if os.Getenv("NOTHING_TEST_BUILD_TOOLS") != "1" {
		t.Skip("set NOTHING_TEST_BUILD_TOOLS=1 with everything installed")
	}
	repo, good, bad, _ := buildRepo(t)
	everything, err := exec.LookPath("everything")
	if err != nil {
		t.Fatal(err)
	}
	for name, j := range jobs {
		j.Run.User = ""
		if name != "join" {
			j.Run.Env["REPO"] = repo
			j.Run.Env["PATH"] = filepath.Dir(everything) + ":/usr/bin:/bin:/usr/sbin:/sbin"
		}
		jobs[name] = j
	}
	c := newCluster(t, 1)
	c.startNode("n1", map[string]string{"ci": "build"})
	c.startNode("n2", map[string]string{"ci": "test"})
	c.apply("kind: Workflow\nname: ci-distributed\nspec: " + string(w.SpecJSON()))
	for _, ref := range []string{good, bad} {
		name := c.startRun("ci-distributed", map[string]string{"ref": ref})
		r := c.runEnds(name, 30*time.Second)
		build, test, join := r.Status.Jobs["build"], r.Status.Jobs["test"], r.Status.Jobs["join"]
		if build.Node != "n1" || test.Node != "n2" || build.Phase != spec.JobSucceeded || build.Outputs["commit"] != ref {
			t.Fatalf("%s: build %+v, test %+v", name, build, test)
		}
		if ref == good {
			if r.Status.Phase != spec.RunSucceeded || test.Phase != spec.JobSucceeded || join.Phase != spec.JobSucceeded || join.Outputs["commit"] != ref {
				t.Fatalf("%s: test %+v, join %+v", name, test, join)
			}
		} else if r.Status.Phase != spec.RunFailed || test.Phase != spec.JobFailed || join.Phase != spec.JobSkipped || len(join.Jobs) != 0 {
			t.Fatalf("%s: failed test must block join: test %+v, join %+v", name, test, join)
		}
	}
}

// Exercise the shipped workflow with real tools and a temporary offline install.
// The optional tools need permission to start everything's own OS sandbox.
func TestBuildWorkflow(t *testing.T) {
	if os.Getenv("NOTHING_TEST_BUILD_TOOLS") != "1" {
		t.Skip("set NOTHING_TEST_BUILD_TOOLS=1 with everything and zgap installed")
	}
	repo, good, bad, other := buildRepo(t)
	w := buildWorkflowExample(t, "ci.yaml", true)
	mirror := filepath.Join(t.TempDir(), "app-artifacts")
	store := t.TempDir()
	if err := os.Chmod(store, 0700); err != nil {
		t.Fatal(err)
	}
	cli := filepath.Join(t.TempDir(), "nothing")
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", cli, "../../cmd/nothing")
	build.Env = append(os.Environ(), "GOPROXY=off", "GOTOOLCHAIN=local")
	if b, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build nothing: %v: %s", err, b)
	}
	cache, home := t.TempDir(), t.TempDir()
	zgap, err := exec.LookPath("zgap")
	if err != nil {
		t.Fatal(err)
	}
	for name, j := range w.Spec.Jobs {
		j.Run.User = ""
		if j.Run.Env == nil {
			j.Run.Env = spec.StringMap{}
		}
		j.Run.Env["HOME"] = home
		j.Run.Env["PATH"] = filepath.Dir(zgap) + ":/usr/bin:/bin:/usr/sbin:/sbin"
		switch name {
		case "checkout":
			j.Run.Env["REPO"] = repo
		case "test", "build":
			if j.Run.Env["EVERYTHING_CACHE"] != "/var/cache/app-build" {
				t.Fatal("missing shared action cache")
			}
			j.Run.Env["EVERYTHING_CACHE"] = cache
		case "archive":
			if j.Run.Exec != "nothing" || len(j.Run.Args) < 6 || j.Run.Args[3] != "/var/lib/app-artifacts" || j.Run.Args[5] != "/mnt/ci/app-artifacts" {
				t.Fatal("unexpected archive job")
			}
			j.Run.Exec = cli
			j.Run.Args[3] = store
			j.Run.Args[5] = mirror
		}
		w.Spec.Jobs[name] = j
	}
	c := newClusterWith(t, func(c *cluster) { c.scheme = "https" }, 1)
	c.apply(`kind: Service
name: primary
spec:
  placement: {nodes: {release: web}}
  ports: [http]
  run: {exec: sleep 10}
  ready: {http: /verify}
---
kind: Route
name: web
spec:
  host: app.example.com
  port: http
  service: primary
  limits: {backendTimeout: 2s}
`)
	c.startNode("n1", map[string]string{"ci": "app"})
	c.apply("kind: Workflow\nname: build\nspec: " + string(w.SpecJSON()))
	for _, tc := range []struct {
		ref, failed string
		cached      bool
	}{
		{ref: "main", failed: "checkout"},
		{ref: good[:12], failed: "checkout"},
		{ref: other, failed: "checkout"},
		{ref: bad, failed: "test"},
		{ref: good, failed: "archive"}, // no mount
		{ref: good},
		{ref: good, cached: true},
	} {
		name := c.startRun("build", map[string]string{"ref": tc.ref})
		r := c.runEnds(name, 30*time.Second)
		want := spec.RunSucceeded
		if tc.failed != "" {
			want = spec.RunFailed
		}
		wantSkipped := tc.failed == "checkout" || tc.failed == "test"
		if r.Status.Phase != want ||
			tc.failed != "" && r.Status.Jobs[tc.failed].Phase != spec.JobFailed ||
			wantSkipped && r.Status.Jobs["package"].Phase != spec.JobSkipped {
			for job := range w.Spec.Jobs {
				for _, in := range c.instances("Job/" + spec.RunJobName(name, job, 0)) {
					t.Logf("%s: %s", job, c.logs(in.Name))
				}
			}
			t.Fatalf("%s: expected failure at %q, got %s %s", name, tc.failed, r.Status.Phase, r.Status.Message)
		}
		if tc.ref == good || tc.ref == bad {
			state := "success"
			if tc.failed != "" {
				state = "failure"
			}
			checkStatusPreview(t, cli, r, tc.ref, state)
		}
		if tc.cached {
			for _, job := range []string{"test", "build"} {
				ins := c.instances("Job/" + spec.RunJobName(name, job, 0))
				if len(ins) != 1 {
					t.Fatal(summary(ins))
				}
				if got := c.logs(ins[0].Name); !strings.Contains(got, ": 0 ran,") || !strings.Contains(got, "cached") {
					t.Fatalf("%s missed cache: %s", job, got)
				}
			}
		}
		if tc.failed != "" {
			if entries, err := os.ReadDir(store); err != nil || len(entries) != 0 {
				t.Fatalf("unexpected artifacts after failure: %v %v", entries, err)
			}
			if _, err := os.Stat(mirror); !os.IsNotExist(err) {
				t.Fatalf("created missing mirror: %v", err)
			}
			if tc.failed == "archive" {
				// Simulate mounting the persistent volume for the subsequent runs.
				if err := os.Mkdir(mirror, 0700); err != nil {
					t.Fatal(err)
				}
			}
			continue
		}
		pkgPath := filepath.Join(c.dir, "n1", "workspaces", name, "app.zgap")
		pkg, err := os.ReadFile(pkgPath)
		if err != nil || len(pkg) == 0 || r.Status.Jobs["package"].Outputs["sha256"] != fmt.Sprintf("%x", sha256.Sum256(pkg)) {
			t.Fatalf("%s: package or digest missing: %v", name, err)
		}
		dst := filepath.Join(t.TempDir(), "app.zgap")
		from := store
		if tc.cached {
			// Restore for staging with neither the workspace package nor local store.
			if err := os.Remove(pkgPath); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(store); err != nil {
				t.Fatal(err)
			}
			from = mirror
		}
		get := exec.CommandContext(t.Context(), cli, "artifact", "get", "-dir", from, r.Status.Jobs["package"].Outputs["sha256"], dst)
		if b, err := get.CombinedOutput(); err != nil {
			t.Fatalf("artifact get: %v: %s", err, b)
		}
		if b, err := os.ReadFile(dst); err != nil || !bytes.Equal(pkg, b) {
			t.Fatalf("retrieved artifact differs: %v", err)
		}
		if tc.cached {
			checkBuildStage(t, c, name, good, home, zgap, dst, buildProgram, pkg)
		}
	}
}

// No release nodes or listeners. Install the actual archived bytes into a
// temporary directory and leave the attached Route waiting for readiness.
func checkBuildStage(t *testing.T, c *cluster, name, sha, home, zgap, dst, program string, pkg []byte) {
	p := server.StageRequest{Run: name, Commit: sha, Host: "files.example.com", Route: "web"}
	for _, action := range []string{"prepare", "attach"} {
		p.Action, p.Approval = action, ""
		if action == "attach" {
			p.Ingress = []string{"edge"}
		}
		for _, approve := range []bool{false, true} {
			var plan server.StagePlan
			if err := c.api.Do(t.Context(), "POST", server.StagePath, p, &plan); err != nil {
				t.Fatal(action, err)
			}
			if plan.Applied != approve || plan.Approval == "" || plan.SHA256 != fmt.Sprintf("%x", sha256.Sum256(pkg)) {
				t.Fatal("unexpected plan", action)
			}
			if !approve {
				p.Approval = plan.Approval
				continue
			}
			if action == "attach" {
				if plan.Check == "" {
					t.Fatal("missing canary revision")
				}
				continue
			}
			var svc spec.ServiceSpec
			if err := json.Unmarshal(plan.ServiceSpec, &svc); err != nil || svc.Run.Fetch[0].SHA256 != plan.SHA256 {
				t.Fatal("unpinned Service", err)
			}
			dir := filepath.Dir(dst)
			args, err := spec.SplitCommand(svc.Run.Exec)
			if err != nil || len(args) == 0 || svc.Run.Fetch[0].As != filepath.Base(dst) || svc.Run.Dir != "" {
				t.Fatal("unexpected launch or package location", err)
			}
			cmd := exec.CommandContext(t.Context(), args[0], append(args[1:], svc.Run.Args...)...)
			cmd.Dir = dir
			cmd.Env = []string{"HOME=" + home, "NOTHING_DIR=" + dir, "PATH=" + filepath.Dir(zgap) + ":/usr/bin:/bin:/usr/sbin:/sbin"}
			if b, err := cmd.CombinedOutput(); err != nil || !bytes.HasSuffix(b, []byte("good\n")) {
				t.Fatalf("launch: %v: %s", err, b)
			}
			file := filepath.Join(dir, "bin", "app")
			if b, err := os.ReadFile(file); err != nil || string(b) != program {
				t.Fatal("wrong installed file", err)
			}
			if info, err := os.Stat(file); err != nil || info.Mode()&0100 == 0 {
				t.Fatal("not executable", err)
			}
		}
	}
}

func checkStatusPreview(t *testing.T, cli string, r *spec.WorkflowRun, sha, state string) {
	t.Helper()
	data, err := json.Marshal(r.Object())
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), cli, "commit-status", "-repo", "org/app", "-workflow", "build", "-require", "archive", "-sha", sha)
	cmd.Env = []string{}
	cmd.Stdin = bytes.NewReader(data)
	var plan struct{ Status struct{ State string } }
	b, err := cmd.CombinedOutput()
	if err != nil || json.Unmarshal(b, &plan) != nil || plan.Status.State != state {
		t.Fatalf("expected %s preview: %v: %s", state, err, b)
	}
}
