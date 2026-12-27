package spec

import "reflect"

// Sandboxed is the positive list shared by admission and the worker. New
// template fields must not silently grant host access. Only the environment
// can expand sources: command arguments would put values in ctr's argv.
func (t *Template) Sandboxed() bool {
	r := t.Run
	if r.Runtime != RuntimeContainerd || r.Image == "" || r.User != "65532:65532" || len(Refs(r.Exec)) != 0 {
		return false
	}
	for _, arg := range r.Args {
		if len(Refs(arg)) != 0 {
			return false
		}
	}
	cpu, mem := t.Resources.Caps()
	if cpu < 10 || mem <= 0 || cpu != t.Resources.CPU || mem != t.Resources.Memory {
		return false
	}
	allowed := Template{Run: Run{Image: r.Image, Runtime: r.Runtime, User: r.User, Exec: r.Exec, Args: r.Args, Env: r.Env}, Env: t.Env, Resources: t.Resources}
	return reflect.DeepEqual(*t, allowed)
}
