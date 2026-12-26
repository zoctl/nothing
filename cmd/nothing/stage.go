package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"reflect"
	"strings"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

const stageUsage = "nothing stage prepare|attach -run build-N -commit SHA -route NAME -host ARTIFACTS [-ingress NODE,...] [-approve PLAN]"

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
	if err := postPlan(ctx, client, "stage", server.StagePath, p, &plan); err != nil {
		return err
	}
	if !matchesStage(p, plan) {
		return errors.New("unexpected stage response; check the cluster before retrying")
	}
	return printJSON(out, plan)
}

func matchesStage(p server.StageRequest, plan server.StagePlan) bool {
	if server.ApprovalExpiry(plan.Approval) == 0 || plan.Applied != (p.Approval != "") || plan.Applied && plan.Approval != p.Approval {
		return false
	}
	p.Approval = plan.Approval
	if !reflect.DeepEqual(plan.StageRequest, p) || plan.WorkflowGeneration == 0 || plan.Current.Name != p.Route ||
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
