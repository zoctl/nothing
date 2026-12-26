package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestDiagnose(t *testing.T) {
	r := doctorCluster()
	r["/v1/objects/Node"] = `[{"kind":"Node","name":"b","status":{"ready":true,"runtimes":["exec"],"cpu":250,"pressure":{"cpuPressure":"clear","ioPressure":"private-data","private-data":"high"}}},
 {"kind":"Node","name":"a","status":{"ready":true,"runtimes":["exec"],"cpu":1000,"disk":4096,"iops":200}}]`
	r["/v1/objects/Service"] = `[{"kind":"Service","name":"web","spec":{"priorityClass":"high","run":{"exec":"private-data"},"resources":{"cpu":500},"placement":{"affinity":{"service":"app","mode":"near"}}},"status":{"message":"no node fits: private-data"}},
 {"kind":"Service","name":"db","spec":{"stable":true}}]`
	r["/v1/objects/Job"] = `[{"kind":"Job","name":"build","status":{"phase":"pending","message":"private-data"}},
 {"kind":"Job","name":"upgrade","spec":{"maintenance":{}},"status":{"phase":"running","maintenance":{"target":"a"}}}]`
	r["/v1/objects/Instance"] = `[{"kind":"Instance","name":"db-0","owner":"Service/db","spec":{"ordinal":0,"node":"gone","desired":"stop"},"status":{"phase":"lost"}},
 {"kind":"Instance","name":"app-1","owner":"Service/app","spec":{"generation":2,"node":"a","desired":"run","template":{"resources":{"cpu":50,"disk":1024,"iops":80}}},"status":{"phase":"pending","message":"private-data","outputs":{"k":"private-data"}}}]`
	for _, tt := range []struct {
		cmd  string
		args []string
		want []string
	}{
		{"capacity", nil, []string{"50/1000", "0/250", "0/?", "1024/4096", "80/200", "cpuPressure=clear,ioPressure=unknown"}},
		{"why-pending", nil, []string{"Instance/app-1: assigned to a; waiting for startup", "Instance/db-0: pinned to gone (node missing)", "Job/build: awaiting assignment", "Service/web: no node fits"}},
		{"explain", []string{"svc", "web"}, []string{"priority class high", "a: fits, rank 1; near Service/app: preference met", "b: not enough cpu; short by 250 millicores"}},
		{"explain", []string{"job", "build"}, []string{"a: reserved for maintenance", "b: fits, rank 1"}},
		{"explain", []string{"job", "upgrade"}, []string{"maintenance uses its own inventory"}},
		{"explain", []string{"instance", "app-1"}, []string{"assigned to a; waiting for startup; owner Service/app generation 2"}},
	} {
		out, err := runDiagnostic(t, r, tt.cmd, tt.args...)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range tt.want {
			if !strings.Contains(out, s) {
				t.Errorf("missing %s: %s", s, out)
			}
		}
		out, err = runDiagnostic(t, r, tt.cmd, append(tt.args, "-o", "json")...)
		if err != nil || !json.Valid([]byte(out)) {
			t.Errorf("%s: %v %s", tt.cmd, err, out)
		}
	}
}

func TestDiagnoseDependencies(t *testing.T) {
	r := map[string]string{"/v1/status": `{"caught_up":true}`,
		"/v1/objects/Service": `[{"kind":"Service","name":"web","spec":{
			"run":{"exec":"private-data","args":["${secret.cred.private-data}","$${secret.private-data.key}"]},
			"sidecars":[{"name":"watch","env":{"x":"${config.side.private-data}"}}],
			"files":[{"content":"${secret.cred.b}"}],"volumes":[{"volume":"disk","path":"/private-data"}]}}]`,
		"/v1/objects/Route": `[{"kind":"Route","name":"site","spec":{"service":"web","host":"private-data"}},{"kind":"Route","name":"test","spec":{"service":"other","canaryService":"web"}}]`}
	out, err := runDiagnostic(t, r, "dependencies", "service", "web")
	if err != nil || out != "Service/web\n  inputs: Config/side, Secret/cred, Volume/disk\n  primary for: Route/site\n  canary for: Route/test\n" {
		t.Fatalf("%v: %s", err, out)
	}
	out, err = runDiagnostic(t, r, "dependencies", "service", "web", "-o", "json")
	if err != nil || !json.Valid([]byte(out)) {
		t.Fatal(err, out)
	}
}

func TestDiagnosePendingTry(t *testing.T) {
	r := doctorCluster()
	r["/v1/objects/Job"] = `[{"kind":"Job","name":"retry","status":{"phase":"pending","message":"no node fits: private-data"}}]`
	r["/v1/objects/Instance"] = `[{"kind":"Instance","name":"try1","owner":"Job/retry","spec":{"node":"a","desired":"run"},"status":{"phase":"pending"}}]`
	out, err := runDiagnostic(t, r, "why-pending")
	if err != nil || out != "Instance/try1: assigned to a; waiting for startup\n" {
		t.Fatal(err, out)
	}
}

func TestDiagnoseRunningRetry(t *testing.T) {
	r := doctorCluster()
	r["/v1/objects/Job"] = `[{"kind":"Job","name":"build","generation":2,"status":{"generation":2,"phase":"running","attempts":1,"message":"try 1 failed (private-data), next at 2026-03-01T12:00:00Z"}},
 {"kind":"Job","name":"other","status":{"phase":"running","attempts":1,"message":"private-data"}}]`
	r["/v1/objects/Instance"] = `[{"kind":"Instance","name":"old","owner":"Job/build","spec":{"generation":1,"desired":"run"},"status":{"phase":"running"}},
 {"kind":"Instance","name":"try1","owner":"Job/build","spec":{"generation":2,"desired":"run"},"status":{"phase":"failed","message":"private-data"}}]`
	out, err := runDiagnostic(t, r, "why-pending")
	if err != nil || out != "Job/build: awaiting retry; see nothing explain job build\n" {
		t.Fatal(err, out)
	}
	// The Instance read can be newer than the Job's backoff message.
	for _, tt := range []struct{ desired, phase string }{
		{"run", "running"}, {"stop", "running"}, {"run", "succeeded"},
	} {
		r["/v1/objects/Instance"] = `[{"kind":"Instance","name":"try2","owner":"Job/build",
 "spec":{"generation":2,"node":"a","desired":"` + tt.desired + `"},"status":{"phase":"` + tt.phase + `"}}]`
		out, err = runDiagnostic(t, r, "why-pending", "-o", "json")
		if err != nil || strings.TrimSpace(out) != "[]" {
			t.Fatal(tt, err, out)
		}
	}
}

func TestDiagnoseFailures(t *testing.T) {
	for _, args := range [][]string{{"capacity", "-o", "yaml"}, {"explain", "node", "a"}, {"dependencies", "job", "build"}, {"why-pending", "other"}, {"explain", "service", ".."}} {
		if out, err := runDiagnostic(t, nil, args[0], args[1:]...); out != "" || err == nil {
			t.Fatal(args)
		}
	}
	r := doctorCluster()
	r["/v1/objects/Instance"] = ""
	out, err := runDiagnostic(t, r, "capacity")
	var ae *api.Error
	if out != "" || !errors.As(err, &ae) || ae.Status != http.StatusUnauthorized {
		t.Fatal(err, out)
	}
	r["/v1/status"] = `{"caught_up":false}`
	if out, err = runDiagnostic(t, r, "capacity"); out != "" || err == nil || !strings.Contains(err.Error(), "not caught up") {
		t.Fatal(err, out)
	}
}
