package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func preemptCmd(ctx context.Context, out io.Writer, args []string, client func(string) (*api.Client, error)) error {
	var p server.PreemptRequest
	if len(args) == 4 && args[2] == "-approve" && server.ApprovalExpiry(args[3]) != 0 {
		p.Approval = args[3]
		args = args[:2]
	}
	if len(args) != 2 || spec.ValidName(args[0], 63) != nil || spec.ValidName(args[1], 63) != nil {
		return errors.New("usage: nothing preempt SERVICE INSTANCE [-approve PLAN]")
	}
	p.Service, p.Instance = args[0], args[1]
	var result server.PreemptResult
	if err := postPlan(ctx, client, "preempt", server.PreemptPath, p, &result); err != nil {
		return err
	}
	if result.Service != p.Service || result.Instance != p.Instance || result.UID == 0 ||
		spec.ValidName(result.Node, 63) != nil || spec.ValidName(result.Owner, 63) != nil ||
		result.MinAvailable < 1 || result.Remaining < result.MinAvailable || server.ApprovalExpiry(result.Approval) == 0 ||
		result.Requested != (p.Approval != "") || result.Requested && result.Approval != p.Approval {
		return errors.New("unexpected preemption response; check the cluster before retrying")
	}
	return json.NewEncoder(out).Encode(result)
}
