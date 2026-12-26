package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"strings"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

const receiveUsage = "nothing post-receive -branch BRANCH -workflow WORKFLOW"

func postReceive(ctx context.Context, in io.Reader, out io.Writer, args []string, client func() (*api.Client, error)) error {
	fs := flag.NewFlagSet("post-receive", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	branch := fs.String("branch", "", "exact branch name, without refs/heads/")
	workflow := fs.String("workflow", "", "workflow to start")
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		fs.SetOutput(out)
		fs.PrintDefaults()
		return nil
	} else if err != nil || fs.NArg() != 0 || spec.ValidName(*workflow, spec.MaxWorkflowName) != nil ||
		strings.HasPrefix(*branch, "-") || strings.HasPrefix(*branch, "refs/") || !validPushRef("refs/heads/"+*branch) {
		return errors.New("usage: " + receiveUsage)
	}
	commit, err := receivedCommit(in, "refs/heads/"+*branch)
	if err != nil || commit == "" {
		return err
	}
	c, err := client()
	if err != nil {
		return err
	}
	// Git relays stderr to the pusher. Never forward a server response.
	if startPush(ctx, c, *workflow, commit, "git:"+commit) != nil {
		return errors.New("post-receive: workflow start failed or outcome unknown")
	}
	return nil
}

// Git supplies one old-id SP new-id SP full-ref LF per successful update.
// Check every record before starting anything, even after a match.
func receivedCommit(in io.Reader, target string) (string, error) {
	const limit = 1 << 20
	invalid := errors.New("post-receive: invalid Git updates (expected old-id new-id ref, up to 1 MiB)")
	data, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil || len(data) == 0 || len(data) > limit || data[len(data)-1] != '\n' {
		return "", invalid
	}
	var commit string
	var width int
	for line := range strings.SplitSeq(string(data[:len(data)-1]), "\n") {
		old, rest, _ := strings.Cut(line, " ")
		next, ref, _ := strings.Cut(rest, " ")
		if width == 0 {
			width = len(old)
		}
		if len(old) != width || len(next) != width || !spec.ValidGitID(old) || !spec.ValidGitID(next) || !validPushRef(ref) {
			return "", invalid
		}
		if ref == target {
			if commit != "" {
				return "", invalid
			}
			commit = next
		}
	}
	if strings.Trim(commit, "0") == "" { // no match or a deletion
		return "", nil
	}
	return commit, nil
}

func validPushRef(ref string) bool {
	if !strings.HasPrefix(ref, "refs/") || strings.HasSuffix(ref, ".") ||
		strings.Contains(ref, "..") || strings.Contains(ref, "@{") || strings.ContainsAny(ref, " ~^:?*[\\") {
		return false
	}
	for _, c := range ref {
		if c < ' ' || c == 127 {
			return false
		}
	}
	for part := range strings.SplitSeq(ref, "/") {
		if part == "" || part[0] == '.' || strings.HasSuffix(part, ".lock") {
			return false
		}
	}
	return true
}
