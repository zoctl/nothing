package spec

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
)

const maxVariantBytes = 8 << 20

// Expand before apply, so drift, the API, snapshots and the controller see
// exactly the same objects as if each Workflow had been written out by hand.
func (p *YAMLParser) workflowVariants(doc map[string]any, raw any) ([]*Object, error) {
	kind, _ := doc["kind"].(string)
	if k, _ := KnownKind(kind); k != KindWorkflow {
		return nil, errors.New("variants are only for a Workflow")
	}
	for k := range doc {
		switch k {
		case "kind", "spec", "labels", "variants":
		default:
			return nil, fmt.Errorf("unexpected field %q: use variants instead of name", k)
		}
	}
	variants, ok := raw.(map[string]any)
	if !ok || len(variants) == 0 || len(variants) > 64 {
		return nil, errors.New("variants: want 1 to 64 workflow names mapped to input defaults")
	}
	names := sortedKeys(variants)
	// Validate the jobs once. Variants change only declared input defaults,
	// never the jobs or which inputs they can reference.
	delete(doc, "variants")
	doc["name"] = names[0]
	base, err := parseDoc(doc)
	if err != nil {
		return nil, err
	}
	w, err := Decode[WorkflowSpec, WorkflowStatus](base)
	if err != nil {
		return nil, err
	}
	defaults := w.Spec.Inputs
	out := make([]*Object, 0, len(names))
	for _, name := range names {
		if err := ValidName(name, MaxWorkflowName); err != nil {
			return nil, fmt.Errorf("variants: %w", err)
		}
		values, ok := variants[name].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("Workflow/%s: want a map of input defaults", name)
		}
		w.Spec.Inputs = maps.Clone(defaults)
		for _, k := range sortedKeys(values) {
			if _, ok := defaults[k]; !ok {
				return nil, fmt.Errorf("Workflow/%s: no input %q", name, k)
			}
			if values[k] == nil {
				return nil, fmt.Errorf("Workflow/%s: input %q can't be null", name, k)
			}
		}
		// Use the same number and boolean conversions as spec.inputs.
		b, err := json.Marshal(values)
		var overrides StringMap
		if err != nil || json.Unmarshal(b, &overrides) != nil {
			return nil, fmt.Errorf("Workflow/%s: inputs must be strings, numbers or booleans", name)
		}
		maps.Copy(w.Spec.Inputs, overrides)
		o := base.Clone()
		o.Name = name
		o.Spec, err = json.Marshal(w.Spec)
		if err != nil {
			return nil, err
		}
		if len(o.Spec) > maxWorkflowSpec {
			return nil, fmt.Errorf("%s: expanded spec exceeds %d KiB", o.Ref(), maxWorkflowSpec>>10)
		}
		b, err = json.Marshal(o)
		if err != nil {
			return nil, err
		}
		if len(b) > maxVariantBytes-p.variantBytes {
			return nil, errors.New("expanded Workflow variants exceed 8 MiB")
		}
		p.variantBytes += len(b)
		out = append(out, o)
	}
	return out, nil
}
