package ctrl

import (
	"fmt"
	"testing"
)

func TestTenantPlacement(t *testing.T) {
	s := newSim(t, "shared", "blue", "red", "limited")
	for _, doc := range []string{
		"kind: Service\nname: compute\nspec: {run: {exec: compute}}",
		"kind: Job\nname: batch\nspec: {run: {exec: batch}}",
		"kind: Service\nname: ordinary\nspec: {run: {exec: ordinary}, every: true}",
		"kind: Job\nname: cleanup\nspec: {run: {exec: cleanup}, every: true}",
	} {
		s.apply(doc)
	}
	v, errs := s.cache.Load(s.st)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	v.Now, v.Seen = s.now, s.seen
	v.NewID = func() string { s.ids++; return fmt.Sprintf("%05d", s.ids) }
	v.TenantOwners = map[string]string{"Service/compute": "blue", "Job/batch": "red"}
	v.TenantWorkers = map[string]string{"blue": "blue", "red": "red", "limited": "blue"}
	for _, key := range []string{"blue", "red"} {
		v.Nodes[key].Status.Limits = []string{"cpu", "memory"}
	}
	Run(v)
	want := map[string]string{"Service/compute": "blue", "Job/batch": "red", "Service/ordinary": "shared", "Job/cleanup": "shared"}
	for _, in := range v.Instances {
		if want[in.Owner] != in.Spec.Node || in.Spec.Tenant != v.TenantOwners[in.Owner] {
			t.Errorf("%s on %s tenant %q", in.Owner, in.Spec.Node, in.Spec.Tenant)
		}
		delete(want, in.Owner)
	}
	if len(want) != 0 {
		t.Fatal("missing assignments", want)
	}
}
