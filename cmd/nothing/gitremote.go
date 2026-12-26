package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const syncUsage = "nothing sync -dir DIR -set NAME [-repo PATH | -remote URL -branch NAME] (-preview | -approve COMMIT [-resume]) [-interval 1m] [-o json [-alerts]]"

type gitRemote struct{ url, branch, protocol string }

func gitBranch(name string) bool { return spec.ValidGitBranch(name) }

func parseGitRemote(raw, branch string) *gitRemote {
	protocol := spec.GitRemoteProtocol(raw)
	if protocol == "" || !gitBranch(branch) {
		return nil
	}
	return &gitRemote{raw, branch, protocol}
}

// Each pass gets a private object database, no work tree files and no
// repository config from a checkout. Never pass the cluster token to Git.
func (r *gitRemote) command(ctx context.Context, dir string, args ...string) *exec.Cmd {
	flags := []string{"-c", "core.hooksPath=" + os.DevNull, "-c", "http.followRedirects=false", "-c", "fetch.fsckObjects=true", "-c", "gc.auto=0"}
	cmd := exec.CommandContext(ctx, "git", append(flags, args...)...)
	cmd.Dir = dir
	cmd.Env = []string{
		"PATH=/usr/bin:/bin", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_CONFIG_NOSYSTEM=1",
		"GIT_ALLOW_PROTOCOL=" + r.protocol, "GIT_TERMINAL_PROMPT=0",
		"GIT_SSH_COMMAND=ssh -F /dev/null -oBatchMode=yes -oStrictHostKeyChecking=yes -oForwardAgent=no -oConnectTimeout=10 -oServerAliveInterval=10",
	}
	cmd.WaitDelay = time.Second
	return cmd
}

func (r *gitRemote) snapshot(ctx context.Context) (string, func(), error) {
	dir, err := os.MkdirTemp("", "nothing-sync-*")
	if err != nil {
		return "", nil, errors.New("cannot create private Git directory")
	}
	cleanup := func() { os.RemoveAll(dir) }
	// Fetch only an exact branch, never a tag of the same name.
	for _, args := range [][]string{
		{"init", "--quiet", "--template=", "--initial-branch=review"},
		{"fetch", "--quiet", "--no-tags", "--no-recurse-submodules", "--depth=1", "--", r.url, "refs/heads/" + r.branch},
		{"update-ref", "HEAD", "FETCH_HEAD"},
	} {
		if r.command(ctx, dir, args...).Run() != nil {
			cleanup()
			return "", nil, errors.New("cannot fetch remote Git branch")
		}
	}
	return dir, cleanup, nil
}

func (r *gitRemote) confirm(ctx context.Context, dir, id string) bool {
	ref := "refs/heads/" + r.branch
	got, err := r.command(ctx, dir, "ls-remote", "--exit-code", "--refs", "--", r.url, ref).Output()
	return err == nil && string(got) == id+"\t"+ref+"\n"
}
