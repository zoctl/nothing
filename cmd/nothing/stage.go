package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"syscall"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const stageUsage = `nothing stage statement -run build-N -commit SHA -route NAME -host ARTIFACTS -uid UID -generation WORKFLOW_GEN FILE
  nothing stage prepare|attach -run build-N -commit SHA -route NAME -host ARTIFACTS [-signature BASE64] [-ingress NODE,...] [-approve PLAN]`

func stageCmd(ctx context.Context, out io.Writer, args []string, client func(string) (*api.Client, error)) error {
	usage := errors.New("usage: " + stageUsage)
	if len(args) == 0 {
		return usage
	}
	p := server.StageRequest{Action: args[0]}
	fs := flag.NewFlagSet("stage", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&p.Run, "run", "", "completed Run")
	fs.StringVar(&p.Commit, "commit", "", "reviewed commit")
	fs.StringVar(&p.Route, "route", "", "primary-only Route")
	fs.StringVar(&p.Host, "host", "", "artifact server name")
	if p.Action == "statement" {
		p.Action = "prepare"
		uid := fs.Uint64("uid", 0, "Run UID")
		gen := fs.Uint64("generation", 0, "Workflow generation")
		if fs.Parse(args[1:]) != nil || fs.NArg() != 1 || *uid == 0 || *gen == 0 || !p.Valid() {
			return usage
		}
		return stageStatement(ctx, out, server.StagePlan{StageRequest: p, RunUID: *uid, WorkflowGeneration: *gen}, fs.Arg(0))
	}
	fs.Func("signature", "Ed25519 signature", func(v string) error {
		if p.Signature != "" || v == "" {
			return usage
		}
		p.Signature = v
		return nil
	})
	fs.Func("ingress", "reporting ingress nodes", func(v string) error {
		if p.Ingress != nil {
			return usage
		}
		p.Ingress = strings.Split(v, ",")
		return nil
	})
	fs.Func("approve", "apply this plan", func(v string) error {
		if v == "" || p.Approval != "" {
			return usage
		}
		p.Approval = v
		return nil
	})
	if fs.Parse(args[1:]) != nil || fs.NArg() != 0 || !p.Valid() {
		return usage
	}
	var plan server.StagePlan
	path := server.StagePath
	if digest := p.Deployment(); digest != "" {
		path += "/" + digest
	}
	if err := postPlan(ctx, client, "stage", path, p, &plan); err != nil {
		return err
	}
	if !matchesStage(p, plan) {
		return errors.New("unexpected stage response; check the cluster before retrying")
	}
	return printJSON(out, plan)
}

// Hash the actual package on the signing host, not a digest from the builder.
func stageStatement(ctx context.Context, out io.Writer, plan server.StagePlan, path string) error {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
		return errors.New("expected a nonempty regular package file")
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(artifactReader{ctx, f}, info.Size()+1))
	if err != nil {
		return err
	}
	if n != info.Size() {
		return errors.New("package changed size")
	}
	plan.SHA256 = fmt.Sprintf("%x", h.Sum(nil))
	_, err = out.Write(plan.Statement())
	return err
}

func matchesStage(p server.StageRequest, plan server.StagePlan) bool {
	if server.ApprovalExpiry(plan.Approval) == 0 || plan.Applied != (p.Approval != "") || plan.Applied && plan.Approval != p.Approval {
		return false
	}
	p.Approval = plan.Approval
	if !reflect.DeepEqual(plan.StageRequest, p) || plan.Deployment != p.Deployment() || plan.WorkflowGeneration == 0 || plan.Current.Name != p.Route ||
		plan.Current.UID == 0 || plan.Current.Generation == 0 || spec.ValidName(plan.Primary, 50) != nil ||
		plan.Primary == plan.Candidate || plan.PrimaryRevision.UID == 0 || plan.PrimaryRevision.Generation == 0 {
		return false
	}
	svc, err := plan.CandidateService()
	steps, metrics := plan.Traffic()
	if err != nil || !bytes.Equal(svc.Spec, plan.ServiceSpec) || !reflect.DeepEqual(steps, plan.CanarySteps) || !reflect.DeepEqual(metrics, plan.CanaryMetrics) {
		return false
	}
	check := ""
	if p.Action == "attach" && plan.Applied {
		check = fmt.Sprintf("%s/%d/%d", p.Route, plan.Current.UID, plan.Current.Generation+1)
	}
	return plan.Check == check && (plan.CandidateUID != 0) == (p.Action == "attach" || plan.Applied)
}
