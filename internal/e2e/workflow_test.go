package e2e

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/zoctl/nothing/internal/server"
	"github.com/zoctl/nothing/internal/spec"
)

func (c *cluster) run(name string) (*spec.WorkflowRun, error) {
	var o spec.Object
	if err := c.do(http.MethodGet, "/v1/objects/Run/"+name, nil, &o); err != nil {
		return nil, err
	}
	return spec.Decode[spec.WorkflowRunSpec, spec.WorkflowRunStatus](&o)
}

func (c *cluster) startRun(workflow string, inputs map[string]string) string {
	c.t.Helper()
	var r server.RunStarted
	c.eventually("run "+workflow, 10*time.Second, func() error {
		return c.do(http.MethodPost, "/v1/workflows/"+workflow+"/run", server.RunRequest{Inputs: inputs}, &r)
	})
	return r.Run
}

func (c *cluster) runEnds(name string, timeout time.Duration) *spec.WorkflowRun {
	c.t.Helper()
	var r *spec.WorkflowRun
	c.eventually(name+" ends", timeout, func() error {
		var err error
		if r, err = c.run(name); err != nil {
			return err
		}
		if !r.Status.Done() {
			return fmt.Errorf("%s %s", r.Status.Phase, r.Status.Message)
		}
		return nil
	})
	return r
}

// A diamond on three servers with real processes: outputs and inputs go
// from job to job, the leader is killed while the middle runs, and each
// job still runs once.
func TestWorkflow(t *testing.T) {
	c := newCluster(t, 3, "n1", "n2")
	c.apply(`
kind: Workflow
name: release
spec:
  inputs: {ref: main}
  jobs:
    version:
      run: {exec: "sh -c 'echo tag=${inputs.ref}-7 >> $NOTHING_OUTPUT'"}
    left:
      needs: [version]
      run: {exec: "sh -c 'sleep 2; echo left ${jobs.version.outputs.tag}'"}
    right:
      needs: [version]
      run: {exec: "sh -c 'sleep 2; echo right $NOTHING_WORKFLOW_RUN'"}
    ship:
      needs: [left, right]
      run: {exec: "sh -c 'echo shipped ${jobs.version.outputs.tag}'"}
    never:
      needs: [ship]
      when: failure
      run: {exec: "true"}
`)
	name := c.startRun("release", map[string]string{"ref": "v1"})
	c.eventually("the middle running", 15*time.Second, func() error {
		r, err := c.run(name)
		if err != nil {
			return err
		}
		if js := r.Status.Jobs["left"]; js == nil || js.Phase != spec.JobRunning {
			return fmt.Errorf("%+v", r.Status.Jobs)
		}
		return nil
	})
	old := c.leader()
	c.stopServer(old)
	c.eventually("another leader", 5*time.Second, func() error {
		if c.leader() == "" {
			return errors.New("no leader")
		}
		return nil
	})

	r := c.runEnds(name, 30*time.Second)
	if r.Status.Phase != spec.RunSucceeded {
		t.Fatalf("%s: %s %+v", name, r.Status.Phase, r.Status.Jobs)
	}
	if r.Status.Jobs["version"].Outputs["tag"] != "v1-7" || r.Status.Jobs["never"].Phase != spec.JobSkipped {
		t.Fatalf("%+v %+v", r.Status.Jobs["version"], r.Status.Jobs["never"])
	}
	for jn, want := range map[string]string{"left": "left v1-7", "right": "right " + name, "ship": "shipped v1-7"} {
		ins := c.instances("Job/" + spec.RunJobName(name, jn, 0))
		if len(ins) != 1 {
			t.Fatalf("%s ran %d times: %s", jn, len(ins), summary(ins))
		}
		if got := c.logs(ins[0].Name); !strings.Contains(got, want) {
			t.Errorf("%s: %q, want %q", jn, got, want)
		}
	}

	// forbid: a second run while one goes is refused.
	c.apply("kind: Workflow\nname: slow\nspec:\n  jobs:\n    a: {run: {exec: sleep 30}, stop: {timeout: 1s}}\n")
	slow := c.startRun("slow", nil)
	err := c.do(http.MethodPost, "/v1/workflows/slow/run", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("second run: %v", err)
	}
	c.eventually("slow running", 10*time.Second, func() error {
		if ins := c.instances("Job/" + spec.RunJobName(slow, "a", 0)); len(ins) != 1 || ins[0].Status.Phase != spec.PhaseRunning {
			return fmt.Errorf("%s", summary(ins))
		}
		return nil
	})
	if err := c.do(http.MethodPost, "/v1/runs/"+slow+"/cancel", nil, nil); err != nil {
		t.Fatal(err)
	}
	if r := c.runEnds(slow, 15*time.Second); r.Status.Phase != spec.RunCancelled {
		t.Fatalf("%+v", r.Status)
	}
	// The job's kept, its instance stopped.
	c.eventually("the instance stopped", 10*time.Second, func() error {
		if ins := c.instances("Job/" + spec.RunJobName(slow, "a", 0)); len(ins) != 1 || ins[0].Status.Phase != spec.PhaseStopped {
			return fmt.Errorf("%s", summary(ins))
		}
		return nil
	})
}

func TestWorkflowVariants(t *testing.T) {
	c := newCluster(t, 1, "n1")
	const manifest = `
kind: Workflow
variants: {test-all: {}, test-ui: {suite: ui}}
spec:
  inputs: {suite: all}
  jobs:
    test:
      run:
        exec: sh -c 'echo suite=$SUITE >> "$NOTHING_OUTPUT"'
        env: {SUITE: "${inputs.suite}"}
`
	c.apply(manifest)
	a := c.startRun("test-all", nil)
	b := c.startRun("test-ui", nil)
	c.apply(strings.Replace(manifest, "suite: ui", "suite: smoke", 1))
	check := func(name, want string) {
		t.Helper()
		r := c.runEnds(name, 15*time.Second)
		if r.Status.Phase != spec.RunSucceeded || r.Status.Jobs["test"].Outputs["suite"] != want {
			t.Fatalf("%s: want suite %s, got %+v", name, want, r.Status)
		}
	}
	check(a, "all")
	check(b, "ui")
	check(c.startRun("test-ui", nil), "smoke")
	check(c.startRun("test-all", map[string]string{"suite": "api"}), "api")
}

// Jobs of a run with a workspace share a directory on one node.
func TestWorkflowWorkspace(t *testing.T) {
	c := newCluster(t, 1, "n1", "n2")
	c.apply(`
kind: Workflow
name: build
spec:
  workspace: true
  jobs:
    fetch: {run: {exec: "sh -c 'echo source > $NOTHING_WORKSPACE/src'"}}
    make: {needs: [fetch], run: {exec: "sh -c 'cat ${workspace}/src'"}}
`)
	name := c.startRun("build", nil)
	r := c.runEnds(name, 20*time.Second)
	if r.Status.Phase != spec.RunSucceeded || r.Status.Jobs["make"].Node != r.Status.Jobs["fetch"].Node {
		t.Fatalf("%s %+v", r.Status.Phase, r.Status.Jobs)
	}
	ins := c.instances("Job/" + spec.RunJobName(name, "make", 0))
	if len(ins) != 1 || !strings.Contains(c.logs(ins[0].Name), "source") {
		t.Fatalf("%s", summary(ins))
	}
}
