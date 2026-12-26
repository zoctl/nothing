package spec

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

const variantSpec = `
labels: {team: ops}
spec:
  inputs: {suite: all, retries: 2, verbose: false}
  jobs:
    test:
      run: {exec: check, args: ["${inputs.suite}", "${inputs.retries}"]}
    approve: {needs: [test], wait: approval}
`

func TestWorkflowVariants(t *testing.T) {
	objects, err := ParseYAML([]byte("kind: Workflow\nvariants: {test-ui: {suite: ui, retries: 3, verbose: true}, test-all: {}}\n" + variantSpec))
	if err != nil || len(objects) != 2 {
		t.Fatalf("variants: %v %v", objects, err)
	}
	for i, name := range []string{"test-all", "test-ui"} {
		yaml := "kind: Workflow\nname: " + name + variantSpec
		if i == 1 {
			yaml = strings.Replace(yaml, "suite: all, retries: 2, verbose: false", "suite: ui, retries: 3, verbose: true", 1)
		}
		plain, err := ParseYAML([]byte(yaml))
		if err != nil || !reflect.DeepEqual(objects[i], plain[0]) {
			t.Fatalf("%s differs from explicit spec: %v", name, err)
		}
		b, err := json.Marshal(objects[i])
		if err != nil {
			t.Fatal(err)
		}
		wire, err := ParseJSON(b)
		if err != nil || !reflect.DeepEqual(objects[i], wire) {
			t.Fatalf("%s API round trip: %v", name, err)
		}
	}
	objects[0].Labels["team"] = "other"
	if objects[1].Labels["team"] != "ops" {
		t.Fatal("shared mutable labels")
	}
}

func TestWorkflowVariantsRefused(t *testing.T) {
	var many strings.Builder
	for i := range 65 {
		fmt.Fprintf(&many, "\n  build-%d: {}", i)
	}
	for _, v := range []string{
		"null", "[]", "{}", "{bad: null}", "{bad: []}", "{Bad: {}}",
		"{ok: {}, wrong: {unknown: x}}", "{bad: {suite: null}}", "{bad: {suite: [one]}}",
		"{bad: {jobs: {}}}", "{bad: {}, bad: {}}", "{one: {}}\nname: conflict",
		"{one: {}}\nName: override", "{one: {}}\nunknown: false", many.String(),
		"{bad: {suite: " + strings.Repeat("a", maxWorkflowSpec) + "}}",
	} {
		if got, err := ParseYAML([]byte("kind: Workflow\nvariants: " + v + variantSpec)); err == nil || got != nil {
			t.Errorf("accepted %.60s", v)
		}
	}
	for _, doc := range []string{
		"kind: Service\nvariants: {a: {}}\nspec: {run: {exec: check}}",
		"kind: Workflow\nvariants: {a: {}}\nspec: {jobs: {a: {needs: [a], wait: approval}}}",
	} {
		if _, err := ParseYAML([]byte(doc)); err == nil {
			t.Error("accepted invalid shared spec")
		}
	}
	if _, err := ParseJSON([]byte(`{"kind":"Workflow","variants":{"a":{}},"spec":{"jobs":{"test":{"wait":"approval"}}}}`)); err == nil {
		t.Error("accepted variants on single-object API")
	}
}

func TestWorkflowVariantsLimits(t *testing.T) {
	var p YAMLParser
	data := []byte("kind: Workflow\nvariants: {a: {}}" + variantSpec)
	if _, err := p.Parse(data); err != nil {
		t.Fatal(err)
	}
	p.variantBytes = maxVariantBytes - p.variantBytes
	if _, err := p.Parse(data); err != nil {
		t.Fatal(err)
	}
	if got, err := p.Parse(data); err == nil || got != nil {
		t.Fatal("accepted expansion past shared limit")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.yaml"), data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b.yaml"), []byte("kind: Workflow\nname: a"+variantSpec), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadFiles([]string{dir}); err == nil || got != nil || !strings.Contains(err.Error(), "Workflow/a twice") {
		t.Fatalf("duplicate: %v %v", got, err)
	}
}
