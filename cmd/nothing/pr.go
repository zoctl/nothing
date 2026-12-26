package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

const prUsage = "nothing pr -repo OWNER/REPO -base BRANCH -at COMMIT -head TOPIC [-approve DIGEST]"

type draftPR struct {
	Base  string `json:"base"`
	Head  string `json:"head"`
	Title string `json:"title"`
	Draft bool   `json:"draft"`
}

type prPlan struct {
	Repo     string  `json:"repo"`
	BaseSHA  string  `json:"baseSHA"`
	HeadSHA  string  `json:"headSHA"`
	Request  draftPR `json:"request"`
	Approval string  `json:"approval,omitempty"`
}

func prCmd(ctx context.Context, out io.Writer, args []string, transport http.RoundTripper) error {
	var p prPlan
	fs := flag.NewFlagSet("pr", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&p.Repo, "repo", "", "GitHub repository")
	fs.StringVar(&p.BaseSHA, "at", "", "reviewed base commit")
	fs.StringVar(&p.Request.Base, "base", "", "base branch")
	fs.StringVar(&p.Request.Head, "head", "", "topic branch")
	var approval string
	fs.Func("approve", "approve the exact draft", func(s string) error {
		if approval != "" || len(s) != 64 {
			return errors.New("expected one approval digest")
		}
		approval = s
		return nil
	})
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		_, err = fmt.Fprintln(out, prUsage)
		return err
	} else if err != nil || fs.NArg() != 0 || !hookRepo.MatchString(p.Repo) || strings.HasSuffix(p.Repo, "/.") || strings.HasSuffix(p.Repo, "/..") ||
		!gitBranch(p.Request.Base) || !gitBranch(p.Request.Head) || p.Request.Base == p.Request.Head ||
		!hookSHA.MatchString(p.BaseSHA) || strings.Trim(p.BaseSHA, "0") == "" {
		return errors.New("usage: " + prUsage)
	}
	token := os.Getenv("NOTHING_GITHUB_PR_TOKEN")
	if !(strings.HasPrefix(token, "github_pat_") || strings.HasPrefix(token, "ghs_")) || strings.ContainsAny(token, " \r\n\t") ||
		os.Getenv("NOTHING_GITHUB_STATUS_TOKEN") != "" || os.Getenv("NOTHING_TOKEN") != "" ||
		os.Getenv("NOTHING_RUN_TOKEN") != "" || os.Getenv("NOTHING_HOOK_SECRET") != "" {
		return errors.New("set NOTHING_GITHUB_PR_TOKEN without cluster, hook or status credentials")
	}
	client := githubClient(transport)
	request := func(path string, body []byte, result any) error {
		method, code := http.MethodGet, http.StatusOK
		if body != nil {
			method, code = http.MethodPost, http.StatusCreated
		}
		req, err := http.NewRequestWithContext(ctx, method, "https://api.github.com/repos/"+p.Repo+path, bytes.NewReader(body))
		if err != nil {
			return errors.New("invalid GitHub request")
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept", "application/vnd.github+json")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "nothing-pr")
		resp, err := client.Do(req)
		if err != nil {
			return errors.New("GitHub request failed")
		}
		defer resp.Body.Close()
		if resp.StatusCode != code {
			return fmt.Errorf("GitHub returned HTTP %d", resp.StatusCode)
		}
		const limit = 256 << 10
		b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		if err != nil || len(b) > limit || json.Unmarshal(b, result) != nil {
			return errors.New("unexpected GitHub reply")
		}
		return nil
	}
	for i, branch := range []string{p.Request.Base, p.Request.Head} {
		var ref struct {
			Ref    string
			Object struct{ Type, SHA string }
		}
		if err := request("/git/ref/heads/"+branch, nil, &ref); err != nil {
			return err
		}
		if ref.Ref != "refs/heads/"+branch || ref.Object.Type != "commit" || !hookSHA.MatchString(ref.Object.SHA) || strings.Trim(ref.Object.SHA, "0") == "" {
			return errors.New("unexpected GitHub branch reply")
		}
		if i == 0 && ref.Object.SHA != p.BaseSHA {
			return errors.New("base branch changed; refresh the checkout and review drift again")
		}
		if i == 1 {
			p.HeadSHA = ref.Object.SHA
		}
	}
	if p.HeadSHA == p.BaseSHA {
		return errors.New("branches have the same tip")
	}
	p.Request.Title = "Review " + p.Request.Head
	p.Request.Draft = true
	data, _ := json.Marshal(p)
	p.Approval = fmt.Sprintf("%x", sha256.Sum256(data))
	if approval == "" {
		return printJSON(out, p)
	}
	if approval != p.Approval {
		return errors.New("approval does not match this draft and both branch tips")
	}
	// GitHub takes branch names, not expected tips. Check the response too:
	// a concurrent push may have changed what the draft contains.
	type tip struct {
		Ref, SHA string
		Repo     struct {
			FullName string `json:"full_name"`
		}
	}
	var got struct {
		Number     int
		Draft      bool
		State      string
		Base, Head tip
	}
	body, _ := json.Marshal(p.Request)
	if err := request("/pulls", body, &got); err != nil {
		return fmt.Errorf("%w; check GitHub before retrying", err)
	}
	if got.Number <= 0 || !got.Draft || got.State != "open" || got.Base.Ref != p.Request.Base || got.Head.Ref != p.Request.Head ||
		got.Base.SHA != p.BaseSHA || got.Head.SHA != p.HeadSHA ||
		!strings.EqualFold(got.Base.Repo.FullName, p.Repo) || !strings.EqualFold(got.Head.Repo.FullName, p.Repo) {
		return errors.New("draft may differ from approval; check GitHub before retrying")
	}
	_, err := fmt.Fprintf(out, "https://github.com/%s/pull/%d\n", p.Repo, got.Number)
	return err
}
