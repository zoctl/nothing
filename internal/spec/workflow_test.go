package spec

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func wf(jobs string) string {
	return "kind: Workflow\nname: w\nspec:\n  inputs: {env: dev}\n  jobs:\n" + jobs
}

func TestWorkflowRefused(t *testing.T) {
	var many strings.Builder
	for i := range 101 {
		fmt.Fprintf(&many, "    j%d: {run: {exec: x}}\n", i)
	}
	cases := []struct{ doc, want string }{
		{wf("    a: {needs: [b], run: {exec: x}}\n    b: {needs: [a], run: {exec: x}}\n"), "cycle"},
		{wf("    a: {needs: [nope], run: {exec: x}}\n"), `needs "nope"`},
		{wf("    a: {run: {exec: 'x ${inputs.ref}'}}\n"), "no such input"},
		{wf("    a: {run: {exec: x}}\n    b: {env: {T: '${jobs.a.outputs.t}'}, run: {exec: x}}\n"), "isn't among the jobs b needs"},
		{wf("    a: {matrix: {n: [1, 2]}, run: {exec: x}}\n    b: {needs: [a], run: {exec: 'x ${jobs.a.outputs.t}'}}\n"), "no outputs"},
		{wf("    a: {run: {exec: 'x ${matrix.n}'}}\n"), "no such matrix key"},
		{wf("    a: {when: sometimes, run: {exec: x}}\n"), "when"},
		{wf("    a: {wait: soon}\n"), "wait"},
		{wf("    a: {wait: approval, run: {exec: x}}\n"), "runs nothing"},
		{wf("    a: {matrix: {a: [1,2,3,4,5,6,7,8], b: [1,2,3,4,5,6,7,8,9]}, run: {exec: x}}\n"), "combinations"},
		{wf("    a: {parallel: 2, run: {exec: x}}\n"), "only with a matrix"},
		{wf("    a: {if: 'secret.a.b=c', run: {exec: x}}\n"), "if"},
		{wf("    a: {if: 'inputs.nope=c', run: {exec: x}}\n"), "no such input"},
		{wf("    a-very-long-job-name-indeed: {run: {exec: x}}\n"), "name"},
		{wf("    a: {cancel: true, run: {exec: x}}\n"), "cancel"},
		{wf("    a: {workspace: x, run: {exec: x}}\n"), "workspace"},
		{wf("    a: {dedicatedWorker: true, run: {exec: x}}\n"), "dedicatedWorker"},
		{wf("    a: {dedicatedWorker: false, run: {exec: x}}\n"), "dedicatedWorker"},
		{"kind: Workflow\nname: w\nspec: {workspace: true, dedicatedWorker: null, jobs: {a: {run: {exec: x}}}}", "boolean"},
		{"kind: Workflow\nname: w\nspec: {dedicatedWorker: true, jobs: {a: {run: {exec: x}}}}", "workspace: true"},
		{"kind: Workflow\nname: w\nspec: {workspace: true, dedicatedWorker: true, jobs: {a: {every: true, run: {exec: x}}}}", "every"},
		{"kind: Job\nname: j\nspec: {dedicatedWorker: true, run: {exec: x}}", "dedicatedWorker"},
		{"kind: Service\nname: s\nspec: {dedicatedWorker: true, run: {exec: x}}", "dedicatedWorker"},
		{"kind: Schedule\nname: s\nspec: {cron: '* * * * *', job: {dedicatedWorker: true, run: {exec: x}}}", "dedicatedWorker"},
		{"kind: Workflow\nname: w\nspec: {workspace: true, dedicatedWorker: true, DedicatedWorker: false, jobs: {a: {run: {exec: x}}}}", "dedicatedWorker"},
		{wf(many.String()), "more than 100"},
		{"kind: Workflow\nname: a-workflow-name-far-too-long\nspec: {jobs: {a: {run: {exec: x}}}}", "name"},
		{"kind: Workflow\nname: w\nspec: {concurrency: sometimes, jobs: {a: {run: {exec: x}}}}", "concurrency"},
		{"kind: Workflow\nname: w\nspec: {}", "at least one"},
		{"kind: Workflow\nname: w\nspec: {parallel: 2, jobs: {a: {run: {exec: x}}}}", "only with concurrency queue"},
		{"kind: Workflow\nname: w\nspec: {concurrency: queue, parallel: -1, jobs: {a: {run: {exec: x}}}}", "negative"},
		{"kind: Workflow\nname: w\nspec: {dedup: always, jobs: {a: {run: {exec: x}}}}", "dedup"},
		{"kind: Workflow\nname: w\nspec: {keepFor: -1h, jobs: {a: {run: {exec: x}}}}", "keepFor"},
		{"kind: Schedule\nname: s\nspec: {cron: '* * * * *', workflow: w, job: {run: {exec: x}}}", "one or the other"},
		{"kind: Schedule\nname: s\nspec: {cron: '* * * * *', workflow: w, concurrency: allow}", "the workflow's"},
		{"kind: Schedule\nname: s\nspec: {cron: '* * * * *', inputs: {a: b}, job: {run: {exec: x}}}", "only with workflow"},
		{"kind: Workflow\nname: w\nspec: {jobs: {a: {run: {exec: x}, files: [{path: f, content: '" + strings.Repeat("x", 300<<10) + "'}]}}}", "KiB"},
	}
	for _, c := range cases {
		_, err := ParseYAML([]byte(c.doc))
		if err == nil || !strings.Contains(err.Error(), c.want) {
			short := c.doc
			if len(short) > 200 {
				short = short[:200]
			}
			t.Errorf("%q: %v, want %q", short, err, c.want)
		}
	}
}

func TestWorkflowParses(t *testing.T) {
	objs, err := ParseYAML([]byte(wf(`    version: {run: {exec: v}}
    build:
      needs: [version]
      matrix: {arch: [arm64, amd64], n: [1, 2]}
      placement: {nodes: {arch: "${matrix.arch}"}}
      env: {REF: "${inputs.env}", TAG: "${jobs.version.outputs.tag}", PW: "${secret.db.pw}"}
      run: {exec: "build ${matrix.arch} ${run.name}"}
    approve: {needs: [build], wait: approval}
    deploy: {needs: [approve, version], if: "inputs.env=prod", run: {exec: "d ${jobs.version.outputs.tag}"}}
    notify: {needs: [deploy], when: failure, run: {exec: n}}
`)))
	if err != nil {
		t.Fatal(err)
	}
	w, err := Decode[WorkflowSpec, WorkflowStatus](objs[0])
	if err != nil {
		t.Fatal(err)
	}
	if w.Spec.Concurrency != "forbid" || w.Spec.KeepCount() != 10 {
		t.Fatalf("%+v", w.Spec)
	}
	order, _ := JobOrder(w.Spec.Jobs)
	if got := strings.Join(order, ","); got != "version,build,approve,deploy,notify" {
		t.Fatal(got)
	}
	b := w.Spec.Jobs["build"]
	combos := b.Combos()
	if len(combos) != 4 || combos[2]["arch"] != "amd64" || combos[1]["n"] != "2" {
		t.Fatal(combos)
	}
	if b.Backoff == 0 {
		t.Fatal("no default backoff")
	}

	objs, err = ParseYAML([]byte("kind: Workflow\nname: q\nspec: {concurrency: queue, parallel: 8, dedup: pending, keepFor: 1h, jobs: {a: {priority: 3, run: {exec: x}}}}"))
	if err != nil {
		t.Fatal(err)
	}
	w, _ = Decode[WorkflowSpec, WorkflowStatus](objs[0])
	if w.Spec.Parallel != 8 || w.Spec.Dedup != DedupPending || w.Spec.KeepFor.D() != time.Hour || w.Spec.Jobs["a"].Priority != 3 {
		t.Fatalf("%+v", w.Spec)
	}
}

func TestValidRunKey(t *testing.T) {
	for k, ok := range map[string]bool{"": true, "item-42": true, "s3://bucket/a b.png": true, "a\nb": false, strings.Repeat("k", MaxRunKey+1): false, "\xff": false} {
		if err := ValidRunKey(k); (err == nil) != ok {
			t.Errorf("%q: %v", k, err)
		}
	}
}

func TestFill(t *testing.T) {
	known := map[string]string{"inputs.a": "1", "inputs.evil": "${secret.x.y}"}
	f := func(r string) (string, bool) { v, ok := known[r]; return v, ok }
	for in, want := range map[string]string{
		"a=${inputs.a} b=${ inputs.a }": "a=1 b=1",
		"${secret.db.pw} $${inputs.a}":  "${secret.db.pw} $${inputs.a}",
		"${inputs.evil}":                "$${secret.x.y}",
		"no refs":                       "no refs",
		"${unclosed":                    "${unclosed",
	} {
		if got := Fill(in, f); got != want {
			t.Errorf("Fill(%q) = %q, want %q", in, got, want)
		}
	}
	j := JobSpec{Template: Template{Run: Run{Exec: "x ${inputs.a}", Args: []string{"${inputs.a}"}}, Env: StringMap{"A": "${inputs.a}"},
		Files: []File{{Path: "f", Content: "${inputs.a}"}}, Placement: Placement{Nodes: Selector{"n": "${inputs.a}"}}}}
	c := j.Fill(f)
	if c.Run.Exec != "x 1" || c.Run.Args[0] != "1" || c.Env["A"] != "1" || c.Files[0].Content != "1" || c.Placement.Nodes["n"] != "1" {
		t.Fatalf("%+v", c)
	}
	if j.Run.Exec != "x ${inputs.a}" || j.Placement.Nodes["n"] != "${inputs.a}" {
		t.Fatal("Fill changed what it copied")
	}
}
