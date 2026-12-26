package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/spec"
)

const commitStatusUsage = "nothing commit-status -repo OWNER/REPO -workflow NAME -require JOB -sha SHA [-approve DIGEST]"

// Only these fields leave the reporter. In particular a Run can carry
// arbitrary job outputs, commands, inputs and failure messages.
type githubStatus struct {
	State       string `json:"state"`
	Context     string `json:"context"`
	Description string `json:"description"`
}

type statusPlan struct {
	Repo       string       `json:"repo"`
	SHA        string       `json:"sha"`
	Run        string       `json:"run"`
	UID        uint64       `json:"uid"`
	Version    uint64       `json:"version"`
	Generation uint64       `json:"workflowGeneration"`
	Status     githubStatus `json:"status"`
	Approval   string       `json:"approval,omitempty"`
}

func commitStatus(ctx context.Context, in io.Reader, out io.Writer, args []string, transport http.RoundTripper) error {
	fs := flag.NewFlagSet("commit-status", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var plan statusPlan
	fs.StringVar(&plan.Repo, "repo", "", "GitHub repository")
	fs.StringVar(&plan.SHA, "sha", "", "expected commit")
	workflow := fs.String("workflow", "", "expected workflow")
	job := fs.String("require", "", "job required for success")
	var approve string
	fs.Func("approve", "send the exact preview", func(s string) error {
		if approve != "" || len(s) != 64 {
			return errors.New("expected one approval digest")
		}
		approve = s
		return nil
	})
	if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
		_, err = fmt.Fprintln(out, commitStatusUsage)
		return err
	} else if err != nil || fs.NArg() != 0 || !hookRepo.MatchString(plan.Repo) ||
		strings.HasSuffix(plan.Repo, "/.") || strings.HasSuffix(plan.Repo, "/..") ||
		!hookSHA.MatchString(plan.SHA) || plan.SHA == strings.Repeat("0", 40) ||
		spec.ValidName(*workflow, spec.MaxWorkflowName) != nil || spec.ValidName(*job, spec.MaxWorkflowJobName) != nil {
		return errors.New("usage: " + commitStatusUsage)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	const maxRun = 8 << 20
	data, err := io.ReadAll(io.LimitReader(in, maxRun+1))
	var r spec.WorkflowRun
	if err != nil || len(data) > maxRun || json.Unmarshal(data, &r) != nil || r.Kind != spec.KindRun || r.UID == 0 || r.Version < r.UID ||
		r.Owner != spec.KindWorkflow+"/"+*workflow || r.Spec.Workflow != *workflow || r.Spec.Generation == 0 || r.Spec.Number < 1 ||
		r.Name != spec.RunName(*workflow, r.Spec.Number) || r.Spec.Inputs["ref"] != plan.SHA {
		return errors.New("expected one matching Run JSON with inputs.ref set to the full commit (up to 8 MiB)")
	}
	plan.Run, plan.UID, plan.Version, plan.Generation = r.Name, r.UID, r.Version, r.Spec.Generation
	plan.Status, err = runCommitStatus(&r, *job)
	if err != nil {
		return err
	}
	// Bind approval to both the destination and this revision of the Run.
	preview, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	plan.Approval = fmt.Sprintf("%x", sha256.Sum256(preview))
	if approve == "" {
		return printJSON(out, plan)
	}
	if approve != plan.Approval {
		return errors.New("commit status approval does not match this preview")
	}
	if err := plan.post(ctx, transport); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "posted %s %s %s %s\n", plan.Repo, plan.SHA, plan.Status.Context, plan.Status.State)
	return err
}

func runCommitStatus(r *spec.WorkflowRun, job string) (githubStatus, error) {
	j, ok := r.Spec.Jobs[job]
	if !ok || j.Wait != "" {
		return githubStatus{}, errors.New("required job missing or a wait step")
	}
	s := githubStatus{Context: "nothing/" + r.Spec.Workflow + "/" + job, Description: r.Name + ": " + r.Status.Phase}
	invalid := errors.New("invalid Run status")
	finished := !r.Status.Finished.IsZero()
	if r.Status.Done() != finished {
		return githubStatus{}, invalid
	}
	switch r.Status.Phase {
	case spec.RunPending, spec.RunRunning:
		s.State = "pending"
	case spec.RunFailed:
		s.State = "failure"
	case spec.RunCancelled:
		s.State = "error"
	case spec.RunSucceeded:
		if r.Spec.Cancel || len(r.Status.Jobs) != len(r.Spec.Jobs) {
			return githubStatus{}, invalid
		}
		for name := range r.Spec.Jobs {
			js := r.Status.Jobs[name]
			if js == nil || js.Phase != spec.JobSucceeded && js.Phase != spec.JobSkipped {
				return githubStatus{}, invalid
			}
		}
		s.State = "success"
		if r.Status.Jobs[job].Phase == spec.JobSkipped {
			s.State, s.Description = "error", r.Name+": "+job+" skipped"
		}
	default:
		return githubStatus{}, invalid
	}
	return s, nil
}

func hasClusterOrHookCredentials() bool {
	return os.Getenv("NOTHING_TOKEN") != "" || os.Getenv("NOTHING_RUN_TOKEN") != "" ||
		os.Getenv("NOTHING_PREVIEW_TOKEN") != "" || os.Getenv("NOTHING_HOOK_SECRET") != ""
}

func (p statusPlan) post(ctx context.Context, transport http.RoundTripper) error {
	token := os.Getenv("NOTHING_GITHUB_STATUS_TOKEN")
	if !(strings.HasPrefix(token, "github_pat_") || strings.HasPrefix(token, "ghs_")) || strings.ContainsAny(token, " \t\r\n") ||
		os.Getenv("NOTHING_GITHUB_PR_TOKEN") != "" || hasClusterOrHookCredentials() {
		return errors.New("set NOTHING_GITHUB_STATUS_TOKEN to a fine-grained or installation token without cluster or hook credentials")
	}
	body, err := json.Marshal(p.Status)
	if err != nil {
		return err
	}
	url := "https://api.github.com/repos/" + p.Repo + "/statuses/" + p.SHA
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return errors.New("invalid GitHub status request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "nothing-commit-status")
	client := githubClient(transport)
	resp, err := client.Do(req)
	if err != nil {
		return errors.New("GitHub status request failed; check the commit before retrying")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("GitHub status returned HTTP %d", resp.StatusCode)
	}
	const maxResponse = 64 << 10
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	var got struct {
		ID int64 `json:"id"`
		githubStatus
	}
	if err != nil || len(data) > maxResponse || json.Unmarshal(data, &got) != nil || got.ID <= 0 || got.githubStatus != p.Status {
		return errors.New("unexpected GitHub status reply; check the commit before retrying")
	}
	return nil
}

func githubClient(transport http.RoundTripper) *http.Client {
	if transport == nil {
		transport = &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, DisableKeepAlives: true, MaxResponseHeaderBytes: 64 << 10}
	}
	return &http.Client{Transport: transport, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
