package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/spec"
)

func edit(ctx context.Context, out io.Writer, c *api.Client, args []string, dry bool) (err error) {
	if len(args) == 1 {
		args = strings.Split(args[0], "/")
	}
	if len(args) != 2 {
		return errors.New("usage: nothing edit [-dry] KIND NAME | KIND/NAME")
	}
	kind, ok := spec.KnownKind(args[0])
	if !ok {
		return fmt.Errorf("unknown kind %q", args[0])
	}
	if kind == spec.KindSecret {
		return errors.New("use nothing secret set NAME KEY instead of writing a Secret to disk")
	}
	if !slices.Contains(spec.Applied, kind) {
		return fmt.Errorf("%s objects are written by the cluster, not applied", kind)
	}
	if err := spec.ValidName(args[1], 63); err != nil {
		return err
	}
	path := "/v1/objects/" + kind + "/" + args[1]
	var cur spec.Object
	if err := c.Do(ctx, http.MethodGet, path, nil, &cur); err != nil {
		return err
	}
	if cur.Kind != kind || cur.Name != args[1] || cur.Generation == 0 {
		return fmt.Errorf("invalid response for %s/%s", kind, args[1])
	}
	if cur.Owner != "" {
		return fmt.Errorf("%s is managed by %s", cur.Ref(), cur.Owner)
	}

	var original bytes.Buffer
	doc := spec.Object{Meta: spec.Meta{Kind: kind, Name: cur.Name, Labels: cur.Labels}, Spec: cur.Spec}
	if err := printYAML(&original, doc); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "nothing-edit-")
	if err != nil {
		return err
	}
	file := filepath.Join(dir, strings.ToLower(kind)+"-"+cur.Name+".yaml")
	// Keep a failed edit, but normally remove even the editor's backups.
	defer func() {
		if err != nil {
			b, readErr := os.ReadFile(file)
			if readErr == nil && !bytes.Equal(b, original.Bytes()) && len(bytes.TrimSpace(b)) != 0 {
				err = fmt.Errorf("%w; edits saved in %s", err, file)
				return
			}
		}
		os.RemoveAll(dir)
	}()
	obj, err := editYAML(ctx, file, original.Bytes(), cur.Ref(), isTerminal(int(os.Stdin.Fd())))
	if err != nil {
		return err
	}
	if obj == nil || (maps.Equal(cur.Labels, obj.Labels) && bytes.Equal(cur.Spec, obj.Spec)) {
		fmt.Fprintf(out, "%s unchanged\n", cur.Ref())
		return nil
	}
	// A label change doesn't advance the generation and a replacement
	// can have the same generation. Check both again before applying.
	var now spec.Object
	if err := c.Do(ctx, http.MethodGet, path, nil, &now); err != nil {
		return err
	}
	if now.UID != cur.UID || now.Generation != cur.Generation || !maps.Equal(now.Labels, cur.Labels) {
		return fmt.Errorf("%s changed during the edit; open it again", cur.Ref())
	}
	req := newCheckedApply([]*spec.Object{obj})
	req.match(now.Meta)
	rs, err := req.send(ctx, c, dry)
	if err != nil {
		return err
	}
	return printApply(out, rs, dry)
}

func editYAML(ctx context.Context, file string, original []byte, ref string, interactive bool) (*spec.Object, error) {
	editor := cmp.Or(os.Getenv("NOTHING_EDITOR"), os.Getenv("VISUAL"), os.Getenv("EDITOR"), "vi")
	argv, err := spec.SplitCommand(editor)
	if err != nil {
		return nil, err
	}
	if len(argv) == 0 || argv[0] == "" {
		return nil, errors.New("empty editor command")
	}
	data := original
	var header []byte
	var invalid error
	for {
		if err := os.WriteFile(file, append(header, data...), 0600); err != nil {
			return nil, err
		}
		cmd := exec.CommandContext(ctx, argv[0], append(argv[1:], file)...)
		cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("editor: %w", err)
		}
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		b = bytes.TrimPrefix(b, header)
		if bytes.Equal(b, data) {
			return nil, invalid
		}
		objs, err := spec.ParseYAML(b)
		if err == nil {
			switch {
			case len(objs) == 0:
				return nil, nil
			case len(objs) != 1 || objs[0].Ref() != ref:
				err = fmt.Errorf("keep exactly one object with the original kind and name: %s", ref)
			default:
				return objs[0], nil
			}
		}
		if !interactive {
			return nil, err
		}
		invalid = err
		header = []byte("# " + strings.ReplaceAll(err.Error(), "\n", "\n# ") + "\n")
		data = b
	}
}
