package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
)

func canaryCheck(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	usage := errors.New("usage: nothing canary check [-o json] ROUTE/UID/GENERATION")
	fs := flag.NewFlagSet("canary check", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	format := fs.String("o", "", "output format: json (default: text)")
	if len(args) == 0 || args[0] != "check" || fs.Parse(args[1:]) != nil || fs.NArg() != 1 || (*format != "" && *format != "json") {
		return usage
	}
	pin, err := api.ParseCanaryRead("canary/" + fs.Arg(0))
	if err != nil {
		return usage
	}
	path := "/v1/" + pin.Read()
	if c.IsObserver() {
		if _, err := httpsRequests(ctx, c, "GET", path); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// Never merge a partially decoded failover response with the next one.
	var raw json.RawMessage
	if err := c.DoWithin(ctx, 5*time.Second, "GET", path, nil, &raw); err != nil {
		return diagnostic.ReadError("canary", "leader canary result", err)
	}
	var result api.CanaryResult
	if json.Unmarshal(raw, &result) != nil || result.CanaryRevision != pin || !validCanaryResult(result) {
		return errors.New("invalid leader canary result")
	}
	if *format == "json" {
		err = printJSON(out, result)
	} else {
		_, err = fmt.Fprintf(out, "Route/%s uid=%d generation=%d %s %d%% confirmed=%t\n", pin.Name, pin.UID, pin.Generation, result.Phase, result.Weight, result.Confirmed)
	}
	if err != nil {
		return err
	}
	if !result.Confirmed {
		return errors.New("canary promotion not confirmed")
	}
	return nil
}

func validCanaryResult(r api.CanaryResult) bool {
	if r.Phase == "promoted" {
		return r.Weight == 100
	}
	if r.Confirmed {
		return false
	}
	switch r.Phase {
	case "inactive", "rolledBack", "waiting":
		return r.Weight == 0
	case "observing", "gated", "measuring":
		return r.Weight >= 0 && r.Weight < 100
	case "verifying", "timed":
		return r.Weight >= 0 && r.Weight <= 100
	}
	return false
}
