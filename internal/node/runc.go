package node

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// ctr before containerd 2.0 gives every container an open-files limit of
// 1024 and has no flag to change it, which storage keeping a file per column
// runs out of. So the agent's ctr runs name this binary as their runc, by a
// link called runc in the data directory: Runc raises the limit in the
// bundle's config.json, then runs the real runc. The shim runs it for every
// later kill and delete too, so the link stays.

// RuncLink makes dir/runc a link to this binary and returns its path.
func RuncLink(dir string) (string, error) {
	self, err := os.Executable()
	if err != nil {
		return "", err
	}
	if self, err = filepath.EvalSymlinks(self); err != nil {
		return "", err
	}
	link := filepath.Join(dir, "runc")
	if got, err := os.Readlink(link); err == nil && got == self {
		return link, nil
	}
	tmp := link + ".new"
	os.Remove(tmp)
	if err := os.Symlink(self, tmp); err != nil {
		return "", err
	}
	return link, os.Rename(tmp, link)
}

// Runc is main when this binary runs as runc: it never returns unless the
// real runc can't be run.
func Runc(args []string) error {
	if b := bundle(args); b != "" {
		if err := raiseNofile(filepath.Join(b, "config.json"), nofile()); err != nil {
			fmt.Fprintln(os.Stderr, "nothing runc:", err) // runc runs anyway
		}
	}
	real, err := realRunc()
	if err != nil {
		return err
	}
	return syscall.Exec(real, append([]string{"runc"}, args...), os.Environ())
}

// bundle is the --bundle of a create or run, "" for anything else.
func bundle(args []string) string {
	cmd := ""
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case cmd == "" && !strings.HasPrefix(a, "-"):
			cmd = a
		case (cmd == "create" || cmd == "run") && (a == "--bundle" || a == "-b") && i+1 < len(args):
			return args[i+1]
		case cmd == "create" || cmd == "run":
			if v, ok := strings.CutPrefix(a, "--bundle="); ok {
				return v
			}
		case cmd == "" && (a == "--root" || a == "--log" || a == "--log-format" || a == "--criu"):
			i++ // a global flag's value isn't the command
		}
	}
	return ""
}

// raiseNofile sets RLIMIT_NOFILE in an OCI spec to n where it's lower,
// keeping every other field as it was.
func raiseNofile(path string, n uint64) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var spec map[string]json.RawMessage
	if err := json.Unmarshal(b, &spec); err != nil {
		return err
	}
	var proc map[string]json.RawMessage
	if err := json.Unmarshal(spec["process"], &proc); err != nil || proc == nil {
		return errors.New("spec has no process")
	}
	type rlimit struct {
		Type string `json:"type"`
		Hard uint64 `json:"hard"`
		Soft uint64 `json:"soft"`
	}
	var rl []rlimit
	if raw, ok := proc["rlimits"]; ok {
		if err := json.Unmarshal(raw, &rl); err != nil {
			return err
		}
	}
	found := false
	for i := range rl {
		if rl[i].Type == "RLIMIT_NOFILE" {
			found = true
			rl[i].Hard, rl[i].Soft = max(rl[i].Hard, n), max(rl[i].Soft, n)
		}
	}
	if !found {
		rl = append(rl, rlimit{"RLIMIT_NOFILE", n, n})
	}
	if proc["rlimits"], err = json.Marshal(rl); err != nil {
		return err
	}
	if spec["process"], err = json.Marshal(proc); err != nil {
		return err
	}
	if b, err = json.Marshal(spec); err != nil {
		return err
	}
	return os.WriteFile(path, b, st.Mode().Perm())
}

// realRunc is the first runc on the PATH, or in the usual places, that
// isn't this binary.
func realRunc() (string, error) {
	self, _ := os.Executable()
	self, _ = filepath.EvalSymlinks(self)
	dirs := append(filepath.SplitList(os.Getenv("PATH")), "/usr/local/sbin", "/usr/local/bin", "/usr/sbin", "/usr/bin", "/sbin", "/bin")
	for _, d := range dirs {
		p := filepath.Join(d, "runc")
		st, err := os.Stat(p)
		if err != nil || st.IsDir() || st.Mode()&0o111 == 0 {
			continue
		}
		if r, err := filepath.EvalSymlinks(p); err == nil && r == self {
			continue
		}
		return p, nil
	}
	return "", errors.New("no runc on the PATH")
}
