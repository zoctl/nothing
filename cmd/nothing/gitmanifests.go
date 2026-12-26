package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/zoctl/nothing/internal/spec"
)

const (
	maxGitEntries = 1024
	maxGitObjects = 256
	maxGitBlob    = 1 << 20
	maxGitInput   = 8 << 20
)

var gitManifestDirPart = regexp.MustCompile(`^[a-zA-Z0-9_.][a-zA-Z0-9_.-]*$`)

func validGitDir(dir string) bool {
	if dir == "" || len(dir) > 256 {
		return false
	}
	for part := range strings.SplitSeq(dir, "/") {
		if !gitManifestDirPart.MatchString(part) || part == "." || part == ".." || strings.EqualFold(part, ".git") {
			return false
		}
	}
	return true
}

// gitManifests trusts the local checkout, not the contents of its manifests.
// Resolve HEAD once. Neither paths nor YAML errors belong in drift output.
func gitManifests(ctx context.Context, repo, dir string) (commit string, objs []*spec.Object, err error) {
	if repo == "" || !validGitDir(dir) {
		return "", nil, errors.New("invalid Git checkout or manifest directory")
	}

	commit, err = manifestHead(ctx, repo)
	if err != nil {
		return "", nil, err
	}
	// The trailing slash lists immediate children. -z keeps arbitrary names
	// separate from the metadata, -l gives the size before we read a blob.
	prefix := dir + "/"
	tree, err := manifestGit(ctx, repo, 1<<20, "ls-tree", "--full-tree", "-lz", commit, "--", prefix)
	if err != nil {
		return "", nil, err
	}
	blobs, err := gitManifestBlobs(tree, prefix, len(commit))
	if err != nil {
		return "", nil, err
	}
	var parser spec.YAMLParser
	seen := make(map[string]bool)
	for _, blob := range blobs {
		data, err := manifestGit(ctx, repo, blob.size, "cat-file", "blob", blob.id)
		if err != nil {
			return "", nil, err
		}
		if len(data) != blob.size {
			return "", nil, errors.New("incomplete Git manifest")
		}
		docs, err := parser.Parse(data)
		if err != nil || len(docs) == 0 {
			return "", nil, errors.New("invalid or empty Git manifest")
		}
		if len(docs) > maxGitObjects-len(objs) {
			return "", nil, errors.New("too many Git manifest objects")
		}
		for _, o := range docs {
			if !slices.Contains(spec.GitKinds, o.Kind) {
				return "", nil, errors.New("unsupported Git manifest kind")
			}
			if seen[o.Ref()] {
				return "", nil, errors.New("duplicate Git manifest object")
			}
			seen[o.Ref()] = true
			objs = append(objs, o)
		}
	}
	return commit, objs, nil
}

func manifestHead(ctx context.Context, repo string) (string, error) {
	head, err := manifestGit(ctx, repo, 65, "rev-parse", "--verify", "HEAD^{commit}")
	if err != nil {
		return "", err
	}
	id := strings.TrimSuffix(string(head), "\n")
	if !spec.ValidGitID(id) {
		return "", errors.New("invalid Git commit ID")
	}
	return id, nil
}

type gitManifestBlob struct {
	id   string
	size int
}

// Check the whole listing and the total size before starting any cat-file.
func gitManifestBlobs(tree []byte, prefix string, idLen int) ([]gitManifestBlob, error) {
	if len(tree) > 0 && tree[len(tree)-1] != 0 {
		return nil, errors.New("incomplete Git directory listing")
	}
	if bytes.Count(tree, []byte{0}) > maxGitEntries {
		return nil, errors.New("too many Git directory entries")
	}
	var blobs []gitManifestBlob
	remaining := maxGitInput
	for entry := range strings.SplitSeq(string(tree), "\x00") {
		if entry == "" {
			continue
		}
		meta, path, ok := strings.Cut(entry, "\t")
		fields := strings.Fields(meta)
		name, inDir := strings.CutPrefix(path, prefix)
		if !ok || !inDir || name == "" || strings.Contains(name, "/") || len(fields) != 4 {
			return nil, errors.New("invalid Git directory entry")
		}
		if fields[0] == "040000" && fields[1] == "tree" {
			continue
		}
		if (fields[0] != "100644" && fields[0] != "100755") || fields[1] != "blob" {
			return nil, errors.New("unsupported Git directory entry")
		}
		if !strings.HasSuffix(name, ".yaml") && !strings.HasSuffix(name, ".yml") {
			continue
		}
		id := fields[2]
		if len(id) != idLen || !spec.ValidGitID(id) {
			return nil, errors.New("invalid Git blob ID")
		}
		size, err := strconv.Atoi(fields[3])
		if err != nil || size < 0 || size > maxGitBlob || size > remaining {
			return nil, errors.New("invalid Git manifest size or input too large")
		}
		remaining -= size
		blobs = append(blobs, gitManifestBlob{id, size})
	}
	if len(blobs) == 0 {
		return nil, errors.New("no Git manifests")
	}
	return blobs, nil
}

func manifestGit(ctx context.Context, repo string, limit int, args ...string) ([]byte, error) {
	// Pin discovery to this checkout. In particular, don't inherit Git's
	// repository, config, tracing or transport environment from the caller.
	flags := []string{
		"--git-dir=.git", "--no-pager", "--no-lazy-fetch", "--no-replace-objects", "--literal-pathspecs",
		"-c", "core.hooksPath=" + os.DevNull, "-c", "core.fsmonitor=false",
	}
	cmd := exec.CommandContext(ctx, "git", append(flags, args...)...)
	cmd.Dir = repo
	cmd.Env = []string{
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=" + os.DevNull, "GIT_ALLOW_PROTOCOL=",
		"GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0",
	}
	failure := errors.New("git " + args[0] + " failed")
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, failure
	}
	if err := cmd.Start(); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, failure
	}
	data, readErr := io.ReadAll(io.LimitReader(out, int64(limit)+1))
	if readErr != nil || len(data) > limit {
		_ = cmd.Process.Kill()
	}
	err = cmd.Wait()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if len(data) > limit {
		return nil, errors.New("Git output too large")
	}
	if readErr != nil || err != nil {
		return nil, failure
	}
	return data, nil
}
