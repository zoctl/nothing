package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func promote(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	fs := flag.NewFlagSet("promote", flag.ExitOnError)
	version := fs.Uint64("version", 0, "Route version shown by get routes")
	weight := fs.Int("weight", 0, "target canary percentage awaiting approval")
	rest := parse(fs, args)
	if len(rest) != 1 || spec.ValidName(rest[0], 253) != nil || *version == 0 || *weight < 1 || *weight > 100 {
		return errors.New("usage: nothing promote ROUTE -version V -weight W")
	}
	path := fmt.Sprintf("/v1/routes/%s/promote/%d/%d", rest[0], *version, *weight)
	if strings.HasPrefix(c.Token, server.PromoterPrefix) {
		if _, err := httpsRequests(ctx, c, "POST", path); err != nil {
			return err
		}
	}
	if err := c.Do(ctx, "POST", path, nil, nil); err != nil {
		return err
	}
	if *weight == 100 {
		// Approval commits traffic, not the result of a final HTTP window.
		fmt.Fprintf(out, "Route/%s approved for 100%% traffic; check status with nothing get routes\n", rest[0])
	} else {
		fmt.Fprintf(out, "Route/%s promoted to %d%%\n", rest[0], *weight)
	}
	return nil
}

func scaleService(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	if len(args) != 1 || server.ScalePath(args[0]) == "" {
		return errors.New("usage: nothing scale NAMESPACE/SERVICE/UID/VERSION/REPLICAS")
	}
	path := server.ScalePath(args[0])
	if _, err := httpsRequests(ctx, c, "POST", path); err != nil {
		return err
	}
	if err := c.Do(ctx, "POST", path, nil, nil); err != nil {
		return err
	}
	_, err := fmt.Fprintln(out, "scaled", args[0])
	return err
}

func deployService(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	if len(args) != 3 || args[0] != "-f" || server.DeployPath(args[2]) == "" {
		return errors.New("usage: nothing deploy -f FILE NAMESPACE/SERVICE/UID/VERSION/SHA256")
	}
	path := server.DeployPath(args[2])
	if _, err := httpsRequests(ctx, c, "POST", path); err != nil {
		return err
	}
	file, err := os.Open(args[1])
	if err != nil {
		return err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, server.MaxDeployManifest+1))
	if err != nil {
		return err
	}
	fields := strings.Split(args[2], "/")
	if !server.MatchDeployManifest(raw, fields[4]) {
		return errors.New("need the reviewed manifest up to 1 MiB")
	}
	var result server.ApplyResult
	if err := c.Do(ctx, "POST", path, raw, &result); err != nil {
		return err
	}
	if result.Ref != "Service/"+fields[1] || result.Action != "changed" || result.Generation == 0 {
		return errors.New("unexpected deploy response; check current Service")
	}
	_, err = fmt.Fprintf(out, "deployed %s generation %d\n", result.Ref, result.Generation)
	return err
}

func mintAdmin(out io.Writer, args []string) error {
	fs := flag.NewFlagSet("admin mint", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var ns stringFlags
	fs.Var(&ns, "n", "Service namespace")
	ttl := fs.Duration("ttl", 5*time.Minute, "credential lifetime")
	if len(args) == 0 || args[0] != "mint" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 || len(ns) != 1 {
		return errors.New("usage: nothing admin mint -n NAMESPACE [-ttl 5m] NAME")
	}
	c, err := bearerClient("admin mint")
	if err != nil {
		return err
	}
	credential, err := server.NamespaceAdminToken(c.Token, fs.Arg(0), ns[0], *ttl)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, credential)
	return err
}

func mintPromoter(ctx context.Context, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("promoter mint", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	scope := fs.String("rollback", "", "service or route: kind/name/uid/version/generation")
	run := fs.String("run", "", "one Workflow start: workflow/name/uid/version")
	scale := fs.String("scale", "", "one namespace scale: namespace/service/uid/version/replicas")
	deploy := fs.String("deploy", "", "one reviewed manifest: namespace/service/uid/version/sha256")
	stage := fs.String("stage", "", "one reviewed signed stage request: deployment digest")
	route := fs.String("route", "", "Route name")
	version := fs.Uint64("version", 0, "Route version")
	weight := fs.Int("weight", 0, "awaiting weight")
	ttl := fs.Duration("ttl", 5*time.Minute, "credential lifetime")
	if len(args) == 0 || args[0] != "mint" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 {
		return errors.New("usage: nothing promoter mint (-route ROUTE -version V -weight W | -rollback KIND/NAME/UID/VERSION/GEN | -run workflow/NAME/UID/VERSION | -scale NS/SERVICE/UID/VERSION/REPLICAS | -deploy NS/SERVICE/UID/VERSION/SHA256 | -stage DIGEST) [-ttl 5m] NAME")
	}
	var action string
	mixed := false
	fs.Visit(func(f *flag.Flag) {
		key := f.Name
		switch key {
		case "ttl":
			return
		case "version", "weight":
			key = "route"
		}
		if action != "" && action != key {
			mixed = true
		}
		action = key
	})
	if mixed {
		return errors.New("cannot combine promoter scopes")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c, err := bearerClient("promoter mint")
	if err != nil {
		return err
	}
	var credential string
	switch action {
	case "deploy":
		credential, err = server.DeployToken(c.Token, fs.Arg(0), *deploy, *ttl)
	case "stage":
		credential, err = server.StageToken(c.Token, fs.Arg(0), *stage, *ttl)
	case "scale":
		credential, err = server.ScaleToken(c.Token, fs.Arg(0), *scale, *ttl)
	case "run":
		credential, err = server.WorkflowStartToken(c.Token, fs.Arg(0), *run, *ttl)
	case "rollback":
		credential, err = server.RollbackToken(c.Token, fs.Arg(0), *scope, *ttl)
	default:
		credential, err = server.PromoterToken(c.Token, fs.Arg(0), *route, *version, *weight, *ttl)
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, credential)
	return err
}
