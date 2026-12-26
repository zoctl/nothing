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
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const stageUsage = `nothing stage statement -run WORKFLOW-N -commit SHA -route NAME -host ARTIFACTS -uid UID -generation WORKFLOW_GEN FILE
  nothing stage publish -run WORKFLOW-N -commit SHA -route NAME -host ARTIFACTS -uid UID -generation WORKFLOW_GEN
                        -public-key BASE64 -signature BASE64 -dir ROOT FILE
  nothing stage prepare|attach -run WORKFLOW-N -commit SHA -route NAME -host ARTIFACTS [-signature BASE64]
                        [-ingress NODE,... [-progress-deadline 30m]] [-approve PLAN]
  All stage commands:   [-workflow NAME] [-jobs checkout,test,build,package,archive] [-migration JOB]`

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
	once := func(dst *string) func(string) error {
		return func(v string) error {
			if *dst != "" || v == "" {
				return usage
			}
			*dst = v
			return nil
		}
	}
	fs.Func("workflow", "build Workflow", once(&p.Workflow))
	fs.Func("migration", "required migration job", once(&p.Migration))
	fs.Func("jobs", "checkout,test,build,package,archive job names", func(v string) error {
		if p.Jobs != nil {
			return usage
		}
		p.Jobs = strings.Split(v, ",")
		return nil
	})
	if p.Action == "statement" || p.Action == "publish" {
		publish := p.Action == "publish"
		p.Action = "prepare"
		uid := fs.Uint64("uid", 0, "Run UID")
		gen := fs.Uint64("generation", 0, "Workflow generation")
		var dir string
		var signer server.StageSigner
		if publish {
			fs.Func("signature", "Ed25519 signature", once(&p.Signature))
			fs.Func("public-key", "trusted Ed25519 public key", once(&signer.PublicKey))
			fs.Func("dir", "static file root", once(&dir))
		}
		if fs.Parse(args[1:]) != nil || fs.NArg() != 1 || *uid == 0 || *gen == 0 || !p.Valid() {
			return usage
		}
		plan := server.StagePlan{StageRequest: p, RunUID: *uid, WorkflowGeneration: *gen}
		if publish {
			if dir == "" || signer.PublicKey == "" || p.Signature == "" {
				return usage
			}
			return publishStage(ctx, out, plan, signer, dir, fs.Arg(0))
		}
		return stageStatement(ctx, out, plan, fs.Arg(0))
	}
	fs.Func("signature", "Ed25519 signature", once(&p.Signature))
	fs.Func("ingress", "reporting ingress nodes", func(v string) error {
		if p.Ingress != nil {
			return usage
		}
		p.Ingress = strings.Split(v, ",")
		return nil
	})
	fs.Func("progress-deadline", "time to complete both traffic checks and promotion", func(v string) error {
		d, err := time.ParseDuration(v)
		if err != nil || p.ProgressDeadline != nil {
			return usage
		}
		deadline := spec.Duration(d)
		p.ProgressDeadline = &deadline
		return nil
	})
	fs.Func("approve", "apply this plan", once(&p.Approval))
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

// Keep even partial copies outside the served tree. Check the bytes we
// actually link, not a builder's digest or a path we have to reopen.
func publishStage(ctx context.Context, out io.Writer, plan server.StagePlan, signer server.StageSigner, root, src string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	parent := filepath.Dir(root)
	if root == parent || !hookDir(root, 0022) || !hookDir(parent, 0022) {
		return errors.New("stage publish needs an absolute static root and parent without group or other write access")
	}
	d, err := os.Open(root)
	if err != nil {
		return err
	}
	defer d.Close()
	tmp, err := os.MkdirTemp(parent, ".stage-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	stage, err := os.Open(tmp)
	if err != nil {
		return err
	}
	defer stage.Close()
	pkg := filepath.Join(tmp, "app.zgap")
	defer os.Remove(pkg)
	plan.SHA256, err = copyArtifact(ctx, src, stage, pkg, "")
	if err != nil {
		return err
	}
	if err := signer.VerifySignature(plan); err != nil {
		return err
	}
	info, err := os.Stat(pkg)
	if err != nil || info.Size() == 0 {
		return errors.New("expected a nonempty package")
	}
	if err := os.Chmod(pkg, 0444); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	name := plan.SHA256 + ".zgap"
	if err := os.Link(pkg, filepath.Join(root, name)); err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "https://%s/%s\n", plan.Host, name)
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
