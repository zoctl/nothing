package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

// inputs is a repeatable -i key=value.
type inputs map[string]string

func (in inputs) String() string { return fmt.Sprint(map[string]string(in)) }
func (in inputs) Set(v string) error {
	k, val, ok := strings.Cut(v, "=")
	if !ok || k == "" {
		return fmt.Errorf("-i %q: want key=value", v)
	}
	in[k] = val
	return nil
}

const runUsage = "usage: nothing run [-i key=value]... [-k KEY] [-p PRIORITY] [-f] WORKFLOW | nothing run WORKFLOW -uid U -version V | nothing run SCHEDULE"

// runCmd starts a workflow's run, or a schedule's job (or run) now: the
// workflow when there's one by the name.
func runCmd(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	in := inputs{}
	fs.Var(in, "i", "an input, key=value (repeatable)")
	follow := fs.Bool("f", false, "follow the run's logs and fail when it does")
	key := fs.String("k", "", "a key: the run with it still going instead of a new one")
	prio := fs.Int("p", 0, "priority: higher goes first in a queue")
	uid := fs.Uint64("uid", 0, "reviewed Workflow UID, requires -version")
	version := fs.Uint64("version", 0, "reviewed Workflow version, requires -uid")
	rest := parse(fs, args)
	if len(rest) != 1 {
		return errors.New(runUsage)
	}
	name := rest[0]
	var started server.RunStarted
	// An explicit zero or a missing pin must never fall back to a start by
	// name, even on older servers or when a Schedule shares that name.
	delegated := strings.HasPrefix(c.Token, server.PromoterPrefix)
	checked := delegated
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "uid" || f.Name == "version" {
			checked = true
		}
	})
	if checked {
		if fs.NFlag() != 2 || *uid == 0 || *version == 0 {
			return errors.New("checked start requires only -uid and -version, both positive")
		}
		path, err := api.CheckedRunPath(name, *uid, *version)
		if err != nil {
			return err
		}
		if delegated {
			if _, err := httpsRequests(ctx, c, http.MethodPost, path); err != nil {
				return err
			}
		}
		if err := c.Do(ctx, http.MethodPost, path, nil, &started); err != nil {
			return err
		}
		fmt.Fprintf(out, "Run/%s created\n", started.Run)
		return nil
	}
	err := c.Do(ctx, http.MethodPost, "/v1/workflows/"+url.PathEscape(name)+"/run", server.RunRequest{Inputs: in, Key: *key, Priority: *prio}, &started)
	if api.IsNotFound(err) && len(in) == 0 && *key == "" && *prio == 0 && c.Do(ctx, http.MethodGet, "/v1/objects/"+spec.KindWorkflow+"/"+url.PathEscape(name), nil, nil) != nil {
		var r map[string]string
		if err := c.Do(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(name)+"/run", nil, &r); err != nil {
			if api.IsNotFound(err) {
				return fmt.Errorf("no workflow or schedule %q", name)
			}
			return err
		}
		if r["run"] != "" {
			started.Run = r["run"]
		} else {
			fmt.Fprintf(out, "Job/%s created\n", r["job"])
			return nil
		}
	} else if err != nil {
		return err
	}
	for _, x := range started.Cancelled {
		fmt.Fprintf(out, "Run/%s cancelled\n", x)
	}
	if started.Existing {
		fmt.Fprintf(out, "Run/%s unchanged, it has the key %s\n", started.Run, *key)
	} else {
		fmt.Fprintf(out, "Run/%s created\n", started.Run)
	}
	if !*follow {
		return nil
	}
	return followRun(ctx, out, c, started.Run)
}

// followRun prints a run's logs as its jobs start, until it ends, and
// fails when it does.
func followRun(ctx context.Context, out io.Writer, c *api.Client, name string) error {
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		logs(lctx, out, os.Stderr, c, []string{"-f", "-a", "^" + regexp.QuoteMeta(name) + "-"})
	}()
	var index uint64
	for {
		var o spec.Object
		var err error
		index, err = c.Get(ctx, fmt.Sprintf("/v1/objects/%s/%s?index=%d&wait=1m", spec.KindRun, url.PathEscape(name), index), &o)
		if err != nil {
			return err
		}
		r, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](&o)
		if err != nil {
			return err
		}
		if !r.Status.Done() {
			continue
		}
		// The last lines come in after the run's end is written.
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		stop()
		<-done
		fmt.Fprintf(out, "Run/%s %s%s\n", name, r.Status.Phase, msgOf(r.Status.Message))
		if r.Status.Phase != spec.RunSucceeded {
			return fmt.Errorf("run %s %s", name, r.Status.Phase)
		}
		return nil
	}
}

func msgOf(m string) string {
	if m == "" {
		return ""
	}
	return ": " + m
}

// runAction cancels, approves or reruns a run.
func runAction(ctx context.Context, out io.Writer, c *api.Client, action string, args []string) error {
	fs := flag.NewFlagSet(action, flag.ExitOnError)
	failed := fs.Bool("failed", false, "only the jobs that didn't succeed (rerun)")
	follow := fs.Bool("f", false, "follow the new run's logs (rerun)")
	rest := parse(fs, args)
	usage := map[string]string{
		"cancel":  "usage: nothing cancel RUN | nothing cancel job JOB",
		"approve": "usage: nothing approve RUN JOB",
		"rerun":   "usage: nothing rerun [-failed] [-f] RUN",
	}[action]
	path := ""
	switch {
	case action == "cancel" && len(rest) == 2 && rest[0] == "job":
		return cancelJob(ctx, out, c, rest[1])
	case action == "cancel" && len(rest) == 1:
		path = "/v1/runs/" + url.PathEscape(rest[0]) + "/cancel"
	case action == "approve" && len(rest) == 2:
		path = "/v1/runs/" + url.PathEscape(rest[0]) + "/approve?job=" + url.QueryEscape(rest[1])
	case action == "rerun" && len(rest) == 1:
		path = "/v1/runs/" + url.PathEscape(rest[0]) + "/rerun"
		if *failed {
			path += "?failed=1"
		}
	default:
		return errors.New(usage)
	}
	var r server.RunStarted
	if err := c.Do(ctx, http.MethodPost, path, nil, &r); err != nil {
		return err
	}
	switch action {
	case "cancel":
		fmt.Fprintf(out, "Run/%s cancelling\n", rest[0])
	case "approve":
		fmt.Fprintf(out, "Run/%s %s approved\n", rest[0], rest[1])
	case "rerun":
		for _, x := range r.Cancelled {
			fmt.Fprintf(out, "Run/%s cancelled\n", x)
		}
		fmt.Fprintf(out, "Run/%s created\n", r.Run)
		if *follow {
			return followRun(ctx, out, c, r.Run)
		}
	}
	return nil
}

// cancelJob stops a Job's tries and keeps it, logs and all.
func cancelJob(ctx context.Context, out io.Writer, c *api.Client, name string) error {
	if err := c.Do(ctx, http.MethodPost, "/v1/jobs/"+url.PathEscape(name)+"/cancel", nil, nil); err != nil {
		return err
	}
	fmt.Fprintf(out, "Job/%s cancelling\n", name)
	return nil
}

// runJobsTable is a run's jobs, in the order they run.
func runJobsTable(out io.Writer, o *spec.Object) error {
	r, err := spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](o)
	if err != nil {
		return err
	}
	order, _ := spec.JobOrder(r.Spec.Jobs)
	var rows [][]string
	rows = append(rows, []string{"JOB", "PHASE", "TRIES", "NODE", "TOOK", "MESSAGE"})
	for _, jn := range order {
		js := r.Status.Jobs[jn]
		if js == nil {
			js = &spec.RunJobStatus{Phase: spec.JobPending}
		}
		took := "-"
		if !js.Started.IsZero() {
			end := js.Finished
			if end.IsZero() {
				end = time.Now()
			}
			took = end.Sub(js.Started).Round(time.Second).String()
		}
		msg := js.Message
		if r.Spec.Jobs[jn].Wait == spec.WaitApproval && js.Phase == spec.JobWaiting {
			msg = "nothing approve " + r.Name + " " + jn
		}
		rows = append(rows, []string{jn, js.Phase, fmt.Sprint(js.Tries), dash(js.Node), took, dash(msg)})
	}
	return writeRows(out, rows)
}
