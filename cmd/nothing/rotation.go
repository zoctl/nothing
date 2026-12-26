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

func secretCheck(ctx context.Context, out io.Writer, c *api.Client, args []string) error {
	usage := errors.New("usage: nothing secret check [-o json] NAME/VERSION")
	fs := flag.NewFlagSet("secret check", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	format := fs.String("o", "", "output format: json (default: text)")
	if fs.Parse(args) != nil || fs.NArg() != 1 || (*format != "" && *format != "json") {
		return usage
	}
	pin, ok := api.ParseRotationRead("rotation/" + fs.Arg(0))
	if !ok {
		return usage
	}
	path := "/v1/" + pin.Read()
	if _, err := httpsRequests(ctx, c, "GET", path); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var raw json.RawMessage
	if err := c.DoWithin(ctx, 5*time.Second, "GET", path, nil, &raw); err != nil {
		return diagnostic.ReadError("secret check", "leader rotation result", err)
	}
	// A missing count must not turn an incomplete report into success.
	r := api.RotationResult{Current: -1, Earlier: -1, Unknown: -1, Files: -1}
	if json.Unmarshal(raw, &r) != nil || r.SecretRevision != pin || r.Current < 0 || r.Earlier < 0 || r.Unknown < 0 || r.Files < 0 {
		return errors.New("invalid leader rotation result")
	}
	var err error
	if *format == "json" {
		err = printJSON(out, r)
	} else {
		_, err = fmt.Fprintf(out, "Secret/%s version=%d current=%d earlier=%d unknown=%d files=%d\n", r.Name, r.Version, r.Current, r.Earlier, r.Unknown, r.Files)
	}
	if err != nil {
		return err
	}
	if r.Current == 0 || r.Earlier != 0 || r.Unknown != 0 || r.Files != 0 {
		return errors.New("Secret launch versions not confirmed")
	}
	return nil
}
