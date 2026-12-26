package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Pin every fixture write to a new checkout, even when run from a Git hook.
func manifestCheckout(t *testing.T) (string, func(...string) string, func(string, string)) {
	t.Helper()
	repo := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		flags := []string{"--git-dir=.git", "--work-tree=.", "-c", "core.hooksPath=" + os.DevNull, "-c", "user.name=test", "-c", "user.email=test@example.com"}
		cmd := exec.CommandContext(t.Context(), "git", append(flags, args...)...)
		cmd.Dir = repo
		cmd.Env = []string{"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_ALLOW_PROTOCOL="}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v: %s", args[0], err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q", "--template=", "--object-format=sha1")
	write := func(name, data string) {
		t.Helper()
		path := filepath.Join(repo, name)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return repo, git, write
}

func TestGitManifests(t *testing.T) {
	repo, git, write := manifestCheckout(t)
	write(".gitattributes", "*.yaml filter=trap\n")
	write("env/prod/a.yaml", `kind: Service
name: web
spec: {run: {exec: web}}
---
kind: Route
name: web
spec: {host: web.example.com, service: web}
`)
	write("env/prod/b file.yml", `kind: Config
name: settings
---
kind: Workflow
name: backup
spec: {jobs: {copy: {run: {exec: copy}}}}
---
kind: Schedule
name: nightly
spec: {cron: "0 2 * * *", workflow: backup}
`)
	for _, path := range []string{"outside.yaml", "env/prod/sub/bad.yml", "env/prod/ignore.yaml.txt", "env/prod-old/bad.yaml"} {
		write(path, "invalid")
	}
	git("add", ".")
	git("commit", "-qm", "fixture")
	head := git("rev-parse", "HEAD")
	git("replace", git("rev-parse", "HEAD:env/prod/a.yaml"), git("rev-parse", "HEAD:outside.yaml"))
	git("config", "filter.trap.smudge", "echo invalid")
	write("env/prod/a.yaml", "invalid")
	write("env/prod/untracked.yaml", "invalid")
	t.Setenv("GIT_DIR", filepath.Join(repo, "absent"))
	t.Setenv("GIT_OBJECT_DIRECTORY", repo)
	t.Setenv("GIT_CONFIG_COUNT", "invalid")

	commit, objs, err := gitManifests(t.Context(), repo, "env/prod")
	if err != nil {
		t.Fatal(err)
	}
	if commit != head || len(objs) != 5 {
		t.Fatalf("got %q and %d objects, want %q and 5", commit, len(objs), head)
	}
	for i, want := range []string{"Service/web", "Route/web", "Config/settings", "Workflow/backup", "Schedule/nightly"} {
		if got := objs[i].Ref(); got != want {
			t.Errorf("object %d: got %s, want %s", i, got, want)
		}
	}
	// The checkout must be explicit, not discovered in a parent directory.
	if _, _, err := gitManifests(t.Context(), filepath.Join(repo, "env"), "env/prod"); err == nil {
		t.Error("accepted a subdirectory as the checkout")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := gitManifests(ctx, repo, "env/prod"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled: %v", err)
	}
}

func TestWebGit(t *testing.T) {
	if err := dispatch(t.Context(), os.Stdout, "web", []string{"-git-values"}); err == nil || !strings.Contains(err.Error(), "-git-values requires") {
		t.Fatal("allowed policy values without Git source")
	}
	repo, git, write := manifestCheckout(t)
	if source, err := webGit("", "", "", "", "", ""); source != nil || err != nil {
		t.Fatal("Git must be off by default")
	}
	for _, args := range [][3]string{{".", "env", "prod"}, {repo, "", "prod"}, {repo, "env", ""}, {repo, "../env", "prod"}, {repo, "env", "a/b"}} {
		if source, err := webGit(args[0], "", "", args[1], args[2], ""); source != nil || err == nil {
			t.Error("accepted invalid Git source")
		}
	}
	source, err := webGit(repo, "", "", "env", "prod", "")
	if err != nil || source.Set != "prod" || source.GitHub != nil || source.ShowValues {
		t.Fatal(err)
	}
	// The console can start before the first commit. Each refresh reads
	// the committed tree, not the work in progress or a cached revision.
	for _, name := range []string{"one", "two"} {
		write("env/config.yaml", "kind: Config\nname: "+name+"\nlabels: {gitset: prod}\n")
		git("add", ".")
		git("commit", "-qm", name)
		write("env/config.yaml", "invalid")
		head, objs, err := source.Read(t.Context())
		if err != nil || head != git("rev-parse", "HEAD") || len(objs) != 1 || objs[0].Name != name {
			t.Fatalf("wrong checkout read for %s: %v", name, err)
		}
	}
}

func TestWebGitRemoteFlags(t *testing.T) {
	const remote = "https://example.com/private/deploy.git"
	for _, args := range []string{
		"-git-remote " + remote,
		"-git-branch main",
		"-git-repo /local -git-branch main",
		"-git-repo /local -git-remote " + remote + " -git-branch main",
		"-git-remote " + remote + " -git-branch refs/heads/main",
		"-git-remote " + remote + " -git-branch main..topic",
		"-git-remote file:///private -git-branch main",
		"-git-remote ssh://git@example.com/private -git-branch main",
		"-git-remote http://example.com/private -git-branch main",
		"-git-remote https://private@example.com/deploy -git-branch main",
		"-git-remote " + remote + "?token=private -git-branch main",
	} {
		err := dispatch(t.Context(), os.Stdout, "web", strings.Fields("-git-dir env -git-set prod "+args))
		if err == nil || !strings.Contains(err.Error(), "-git-remote") || strings.Contains(err.Error(), "private") {
			t.Errorf("accepted or exposed invalid remote flags %q: %v", args, err)
		}
	}
	s, err := webGit("", remote, "release/1", "env", "prod", "acme/deploy:main")
	if err != nil || s == nil || s.Read == nil || s.Set != "prod" || s.ShowValues || s.GitHub == nil ||
		s.GitHub.Repo != "acme/deploy" || s.GitHub.Dir != "env" || s.GitHub.Base != "main" {
		t.Fatalf("wrong remote source: %v", err)
	}
}

type webRemoteFixture struct {
	*gitRemote
	path       string
	afterFetch func()
}

func (r *webRemoteFixture) snapshot(ctx context.Context) (string, func(), error) {
	if _, ok := ctx.Deadline(); !ok {
		return "", nil, errors.New("missing fetch deadline")
	}
	dir, cleanup, err := r.gitRemote.snapshot(ctx)
	r.path = dir
	if err == nil && r.afterFetch != nil {
		r.afterFetch()
	}
	return dir, cleanup, err
}

func TestWebRemoteRead(t *testing.T) {
	repo, git, write := manifestCheckout(t)
	write("env/app.yaml", "kind: Config\nname: app\nlabels: {gitset: prod}\n")
	git("add", ".")
	git("commit", "-qm", "release")
	git("branch", "release/1")
	id := git("rev-parse", "HEAD")
	git("commit", "--allow-empty", "-qm", "new tip")
	// Only this fixture can use file transport. Exercise the real fetch and
	// tip check, including a branch moving between the two.
	r := &webRemoteFixture{gitRemote: &gitRemote{"file://" + repo, "release/1", "file"}}
	checkCleanup := func() {
		t.Helper()
		if _, err := os.Stat(r.path); r.path == "" || !os.IsNotExist(err) {
			t.Fatal("expected a discarded private snapshot")
		}
	}
	commit, objs, err := readWebRemote(t.Context(), r, "env")
	if err != nil || commit != id || len(objs) != 1 || objs[0].Name != "app" {
		t.Fatalf("wrong remote branch: %v", err)
	}
	checkCleanup()
	r.afterFetch = func() { git("branch", "-f", "release/1", "HEAD") }
	commit, objs, err = readWebRemote(t.Context(), r, "env")
	if err == nil || commit != "" || objs != nil {
		t.Fatal("returned unconfirmed manifests")
	}
	checkCleanup()
	r.afterFetch = nil
	commit, objs, err = readWebRemote(t.Context(), r, "missing")
	if err == nil || commit != "" || objs != nil {
		t.Fatal("fell back to a prior snapshot")
	}
	checkCleanup()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if commit, objs, err := readWebRemote(ctx, r, "env"); err == nil || commit != "" || objs != nil {
		t.Fatal("ignored request cancellation")
	}
}

func TestWebGitHub(t *testing.T) {
	const project = "acme/infra.deploy:release/1.0"
	if s, err := webGit("", "", "", "", "", project); s != nil || err == nil {
		t.Fatal("enabled GitHub without a checkout")
	}
	repo := t.TempDir()
	for _, bad := range []string{"org/repo", "org/repo:", "org/repo:HEAD", "org/repo:refs/heads/main", "../repo:main", "org/..:main", "org/.:main", "org/r:../main", "org/r:main?x", "org/r:base...topic", "org/r:a.lock", "org/r:main#foo", "org/r:main:next", "https://github.com/org/repo:main"} {
		if s, err := webGit(repo, "", "", "env", "prod", bad); s != nil || err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	s, err := webGit(repo, "", "", "env/prod", "prod", project)
	if err != nil || s.GitHub == nil || s.GitHub.Repo != "acme/infra.deploy" || s.GitHub.Base != "release/1.0" || s.GitHub.Dir != "env/prod" {
		t.Fatalf("wrong GitHub source: %v", err)
	}
}

func TestGitWorkflowVariants(t *testing.T) {
	repo, git, write := manifestCheckout(t)
	write("env/tests.yaml", `kind: Workflow
labels: {gitset: tests}
variants: {test-ui: {suite: ui}, test-all: {}}
spec:
  inputs: {suite: all}
  jobs: {test: {run: {exec: check}}}
`)
	git("add", ".")
	git("commit", "-qm", "two workflows")
	write("env/tests.yaml", "invalid")
	_, objs, err := gitManifests(t.Context(), repo, "env")
	if err != nil || len(objs) != 2 || objs[0].Ref() != "Workflow/test-all" || objs[1].Ref() != "Workflow/test-ui" || objs[1].Labels["gitset"] != "tests" {
		t.Fatalf("committed workflow variants: %v %v", objs, err)
	}
	write("env/other.yaml", "kind: Workflow\nname: test-ui\nspec: {jobs: {job: {run: {exec: check}}}}\n")
	git("add", "env/other.yaml")
	git("commit", "-qm", "duplicate workflow")
	if _, objs, err := gitManifests(t.Context(), repo, "env"); err == nil || objs != nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("accepted duplicate Workflow from Git: %v %v", objs, err)
	}
}

func TestGitManifestsReject(t *testing.T) {
	repo, git, write := manifestCheckout(t)
	const valid = "kind: Config\nname: private-value\n"
	var many strings.Builder
	for i := 0; i <= maxGitObjects; i++ {
		fmt.Fprintf(&many, "---\nkind: Config\nname: item-%d\n", i)
	}
	cases := map[string]string{
		"empty":     "# private-value\n",
		"unknown":   valid + "private-value: true\n",
		"duplicate": valid + "---\nkind: cfg\nname: private-value\n",
		"split":     valid,
		"secret":    "kind: Secret\nname: private-value\n",
		"job":       "kind: Job\nname: private-value\nspec: {run: {exec: test}}\n",
		"pool":      "kind: Pool\nname: private-value\nspec: {labels: {role: worker}, aws: {region: test, group: workers, secret: cloud}}\n",
		"many":      many.String(),
		"large":     valid + "#" + strings.Repeat("x", maxGitBlob),
		"link":      valid,
		"module":    valid,
	}
	for dir, data := range cases {
		write(dir+"/private-path.yaml", data)
	}
	write("split/a.yml", valid)
	write("empty/a.yml", valid)
	write("ignored/only.txt", valid)
	if err := os.Symlink("private-path.yaml", filepath.Join(repo, "link", "second.yml")); err != nil {
		t.Fatal(err)
	}
	git("add", ".")
	git("update-index", "--add", "--cacheinfo", "160000,"+strings.Repeat("a", 40)+",module/second.yml")
	git("commit", "-qm", "fixture")
	cases["missing"], cases["ignored"] = "", ""
	for dir := range cases {
		t.Run(dir, func(t *testing.T) {
			commit, objs, err := gitManifests(t.Context(), repo, dir)
			if err == nil || commit != "" || objs != nil {
				t.Fatalf("got commit %q, %d objects, error %v", commit, len(objs), err)
			}
			if strings.Contains(err.Error(), "private-") || strings.Contains(err.Error(), repo) {
				t.Fatalf("error leaked input: %v", err)
			}
		})
	}
}

func TestGitManifestsListing(t *testing.T) {
	id := strings.Repeat("a", 40)
	entry := fmt.Sprintf("100644 blob %s %d\tprod/app.yaml\x00", id, maxGitBlob)
	full := strings.Repeat(entry, maxGitInput/maxGitBlob)
	if _, err := gitManifestBlobs([]byte(full), "prod/", len(id)); err != nil {
		t.Fatal(err)
	}
	for name, listing := range map[string]string{
		"total size":  full + entry,
		"entry count": entry + strings.Repeat(strings.ReplaceAll(entry, ".yaml", ".txt"), maxGitEntries),
		"truncated":   strings.TrimSuffix(entry, "\x00"),
		"nested":      strings.ReplaceAll(entry, "app.yaml", "sub/app.yaml"),
		"outside":     strings.ReplaceAll(entry, "prod/", "other/"),
		"ref":         strings.ReplaceAll(entry, id, "HEAD"),
		"not hex":     strings.ReplaceAll(entry, id, strings.Repeat("z", len(id))),
	} {
		if _, err := gitManifestBlobs([]byte(listing), "prod/", len(id)); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestGitManifestsOffline(t *testing.T) {
	// No real repository or transport. Only the pinned, local plumbing reads
	// can succeed, even with a SHA-256 checkout and an unusual file name.
	repo := t.TempDir()
	const script = `#!/bin/sh
set -eu
echo called >> calls
[ "${GIT_ALLOW_PROTOCOL-unset}" = "" ]
[ -z "${GIT_TRACE-}" ]
case " $* " in *' --no-lazy-fetch '*) ;; *) exit 1;; esac
case " $* " in *' --no-replace-objects '*) ;; *) exit 1;; esac
while [ "$1" = -c ] || [ "${1#--}" != "$1" ]; do
  if [ "$1" = -c ]; then shift; fi
  shift
done
head=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
blob=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
case "$*" in
  'rev-parse --verify HEAD^{commit}') echo "$head" ;;
  "ls-tree --full-tree -lz $head -- safe/") printf '100644 blob %s 21\tsafe/a\nb.yaml\0' "$blob" ;;
  "cat-file blob $blob") printf 'kind: Config\nname: x\n' ;;
  *) exit 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(repo, "git"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", repo)
	t.Setenv("GIT_TRACE", "1")
	for _, dir := range []string{"", ".", "..", "../safe", "safe/..", "safe/./x", "/safe", "safe/", "a//b", `.git`, `a\b`, "-r", "HEAD:safe", ":(glob)*", "a\nb", strings.Repeat("x", 257)} {
		if _, _, err := gitManifests(t.Context(), repo, dir); err == nil {
			t.Errorf("accepted %q", dir)
		}
	}
	commit, objs, err := gitManifests(t.Context(), repo, "safe")
	if err != nil || commit != strings.Repeat("a", 64) || len(objs) != 1 {
		t.Fatalf("got commit %q, %d objects, error %v", commit, len(objs), err)
	}
	if calls, err := os.ReadFile(filepath.Join(repo, "calls")); err != nil || string(calls) != "called\ncalled\ncalled\n" {
		t.Fatalf("unexpected Git calls: %q, %v", calls, err)
	}
}
