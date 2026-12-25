package spec

import (
	"bytes"
	"strings"
	"testing"
)

func TestRolloutGuard(t *testing.T) {
	const head = "kind: Service\nname: web\nspec:\n  run: {exec: web}\n  "
	for _, bad := range []string{
		"every: true\n  rollout: {guard: {timeout: 2m}}",
		"replicas: 0\n  rollout: {guard: {timeout: 2m}}",
		"rollout: {guard: {}}",
		"rollout: {guard: {timeout: -1s}}",
		"rollout: {guard: {timeout: 2m, observe: -1s}}",
		"rollout: {guard: {timeout: 2m, observe: 2m}}",
		"rollout: {minReady: 1m, guard: {timeout: 2m, observe: 1m}}",
	} {
		if _, err := ParseYAML([]byte(head + bad)); err == nil || !strings.Contains(err.Error(), "rollout.guard") {
			t.Errorf("%s: %v", bad, err)
		}
	}
	for _, good := range []string{
		"rollout: {guard: {timeout: 2m}}",
		"stable: true\n  replicas: 2\n  rollout: {minReady: 10s, guard: {timeout: 2m, observe: 1m}}",
	} {
		if _, err := ParseYAML([]byte(head + good)); err != nil {
			t.Errorf("%s: %v", good, err)
		}
	}
	objs, err := ParseYAML([]byte(head + "rollout: {minReady: 1s}"))
	if err != nil {
		t.Fatal(err)
	}
	s, err := Decode[ServiceSpec, ServiceStatus](objs[0])
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(s.SpecJSON(), []byte("guard")) || bytes.Contains(s.StatusJSON(), []byte("guard")) {
		t.Fatal("guard appeared on an unguarded Service")
	}
}
