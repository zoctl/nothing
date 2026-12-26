package ctrl

import (
	"slices"

	"github.com/zoctl/nothing/internal/spec"
)

// Remove both objects before placement so gc stops the instances in the
// same conditional batch. A stale view must not retire a replacement.
func expirePreviews(v *View) {
	expire(v, v.Routes)
	expire(v, v.Services)
}

func expire[S, T any](v *View, objects map[string]*spec.Typed[S, T]) {
	var due []string
	for name, o := range objects {
		if !o.PreviewUntil.IsZero() && !v.Now.Before(o.PreviewUntil) {
			due = append(due, name)
		}
	}
	slices.Sort(due)
	for _, name := range due {
		remove(v, objects[name], objects)
		v.Atomic = true
	}
}
