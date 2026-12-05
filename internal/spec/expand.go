package spec

import (
	"fmt"
	"strings"
)

// Expand replaces each ${ref} in s with lookup(ref); $${ is a literal ${.
// References are secret.NAME.KEY, config.NAME.KEY, port.NAME, node.ip,
// node.name, node.label.KEY, instance.name, instance.ordinal,
// instance.owner and dir (the instance's directory). A reference lookup
// doesn't know is an error, so a typo doesn't start a task with an empty
// value.
func Expand(s string, lookup func(ref string) (string, bool)) (string, error) {
	if !strings.Contains(s, "${") {
		return s, nil
	}
	var b strings.Builder
	for {
		i := strings.Index(s, "${")
		if i < 0 {
			b.WriteString(s)
			return b.String(), nil
		}
		if i > 0 && s[i-1] == '$' {
			b.WriteString(s[:i-1])
			b.WriteString("${")
			s = s[i+2:]
			continue
		}
		end := strings.IndexByte(s[i:], '}')
		if end < 0 {
			return "", fmt.Errorf("unclosed ${ in %q", s)
		}
		ref := strings.TrimSpace(s[i+2 : i+end])
		v, ok := lookup(ref)
		if !ok {
			return "", fmt.Errorf("${%s}: nothing by that name", ref)
		}
		b.WriteString(s[:i])
		b.WriteString(v)
		s = s[i+end+1:]
	}
}

// Refs lists the references in s, for knowing what to watch.
func Refs(s string) []string {
	var out []string
	Expand(s, func(ref string) (string, bool) {
		out = append(out, ref)
		return "", true
	})
	return out
}

// TemplateRefs is every reference in a template's env, args, exec and
// files.
func (t *Template) Refs() []string {
	var out []string
	add := func(s string) { out = append(out, Refs(s)...) }
	runs := []*Run{&t.Run}
	for i := range t.Sidecars {
		runs = append(runs, &t.Sidecars[i].Run)
	}
	for _, r := range runs {
		add(r.Exec)
		for _, a := range r.Args {
			add(a)
		}
		for _, v := range r.Env {
			add(v)
		}
	}
	for _, v := range t.Env {
		add(v)
	}
	for _, f := range t.Files {
		add(f.Content)
	}
	return out
}

// SourceOf splits secret.NAME.KEY or config.NAME.KEY; ok is false for
// other references.
func SourceOf(ref string) (kind, name, key string, ok bool) {
	parts := strings.SplitN(ref, ".", 3)
	if len(parts) != 3 {
		return "", "", "", false
	}
	switch parts[0] {
	case "secret":
		return KindSecret, parts[1], parts[2], true
	case "config":
		return KindConfig, parts[1], parts[2], true
	}
	return "", "", "", false
}
