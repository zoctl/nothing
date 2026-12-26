package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func doctorCluster() map[string]string {
	return map[string]string{
		"/v1/status": `{"peers":["a:1"],"leader":"a:1","caught_up":true}`,
		"/v1/objects/Node": `[
			{"kind":"Node","name":"a","status":{"ready":true,"address":"a:1","version":"v1","supervisorVersion":"v1","installedVersion":"v1"}},
			{"kind":"Node","name":"b","spec":{"drain":true},"status":{"ready":true,"version":"v1"}}]`,
		"/v1/objects/Service": `[
			{"kind":"Service","name":"off","spec":{"replicas":0}},
			{"kind":"Service","name":"each","spec":{"every":true},"status":{"replicas":1,"ready":1,"updated":1}}]`,
		"/v1/objects/Job": `[{"kind":"Job","name":"retry","status":{"phase":"succeeded"}}]`,
		"/v1/objects/Instance": `[
			{"kind":"Instance","name":"old","spec":{"desired":"stop"},"status":{"phase":"lost"}},
			{"kind":"Instance","name":"try1","owner":"Job/retry","spec":{"desired":"run"},"status":{"phase":"failed"}},
			{"kind":"Instance","name":"try2","owner":"Job/retry","spec":{"desired":"run"},"status":{"phase":"succeeded"}},
			{"kind":"Instance","name":"each-a","owner":"Service/each","spec":{"desired":"run"},"status":{"phase":"running","ready":true}}]`,
	}
}

func runDoctor(t *testing.T, responses map[string]string, args ...string) (string, error) {
	t.Helper()
	return runDiagnostic(t, responses, "doctor", args...)
}

func runDiagnostic(t *testing.T, responses map[string]string, cmd string, args ...string) (string, error) {
	t.Helper()
	seen := map[string]bool{}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.RequestURI()
		body, ok := responses[path]
		if r.Method != http.MethodGet || !ok || seen[path] {
			t.Fatalf("unexpected request: %s %s", r.Method, path)
		}
		seen[path] = true
		if body == "" {
			w.WriteHeader(http.StatusUnauthorized)
			body = `{"error":"private-data"}`
		}
		fmt.Fprint(w, body)
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, Token: "private-data", HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	var err error
	if cmd == "doctor" {
		err = doctor(t.Context(), &out, c, args)
	} else {
		err = diagnose(t.Context(), &out, c, cmd, args)
	}
	if strings.Contains(out.String()+fmt.Sprint(err), "private-data") {
		t.Fatal("private data in output or error")
	}
	return out.String(), err
}

func TestDoctorHealthy(t *testing.T) {
	responses := doctorCluster()
	out, err := runDoctor(t, responses)
	if err != nil || out != "ready voters 1/1 (quorum 1), ready nodes 2/2, 0 findings\n" {
		t.Fatalf("%v: %s", err, out)
	}
	out, err = runDoctor(t, responses, "-o", "json")
	var report doctorReport
	if err != nil || json.Unmarshal([]byte(out), &report) != nil || !report.OK || report.Findings == nil || len(report.Findings) != 0 {
		t.Fatalf("%v: %s", err, out)
	}
}

func TestDoctorFindings(t *testing.T) {
	responses := doctorCluster()
	responses["/v1/status"] = `{"peers":["a:1","b:1","missing:1"],"learners":["c:1"],"leader":""}`
	responses["/v1/objects/Node"] = `[
		{"kind":"Node","name":"c","status":{"address":"c:1","ready":true,"version":"v2","installedVersion":"private-data"}},
		{"kind":"Node","name":"b","status":{"address":"b:1","ready":false,"message":"private-data"}},
		{"kind":"Node","name":"a","status":{"address":"a:1","ready":true,"version":"v1","supervisorVersion":"v0"}}]`
	responses["/v1/objects/Service"] = `[
		{"kind":"Service","name":"web","spec":{"env":{"KEY":"private-data"}},"status":{"replicas":1,"ready":1,"updated":0,"message":"no node fits: private-data"}},
		{"kind":"Service","name":"stale","generation":2,"status":{"generation":1,"replicas":1,"ready":1,"updated":1}}]`
	responses["/v1/objects/Job"] = `[
		{"kind":"Job","name":"wait","status":{"phase":"pending","message":"no nodes"}},
		{"kind":"Job","name":"bad","status":{"phase":"failed","message":"private-data"}}]`
	responses["/v1/objects/Instance"] = `[
		{"kind":"Instance","name":"web-1","spec":{"desired":"run"},"status":{"phase":"running","message":"private-data","outputs":{"key":"private-data"}}}]`
	out, err := runDoctor(t, responses, "-o", "json")
	var report doctorReport
	if err == nil || json.Unmarshal([]byte(out), &report) != nil || report.OK || report.ReadyVoters != 1 || report.Voters != 3 || report.Quorum != 2 || report.ReadyNodes != 2 {
		t.Fatalf("%v: %s", err, out)
	}
	var got []string
	for _, f := range report.Findings {
		got = append(got, f.Check+" "+f.Object)
	}
	want := []string{
		"workload Instance/web-1", "workload Job/bad", "unplaced Job/wait",
		"version Node/a", "readiness Node/b", "version Node/c",
		"quorum Raft", "quorum Raft", "rollout Service/stale", "rollout Service/web",
		"unplaced Service/web", "version cluster",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	text, err := runDoctor(t, responses)
	if err == nil || !strings.Contains(text, "no ready majority") || !strings.Contains(text, "supervisor differs from control") || !strings.Contains(text, "installed binary differs from control") {
		t.Fatalf("%v: %s", err, text)
	}
}

func TestDoctorVoters(t *testing.T) {
	responses := doctorCluster()
	responses["/v1/status"] = `{"peers":["a:1","b:1","c:1"],"leader":"a:1","caught_up":false}`
	responses["/v1/objects/Node"] = `[
		{"kind":"Node","name":"a","status":{"address":"a:1","ready":true}},
		{"kind":"Node","name":"b","status":{"address":"b:1","ready":true}},
		{"kind":"Node","name":"other","status":{"address":"b:1","ready":true}},
		{"kind":"Node","name":"c","status":{"address":"c:1","ready":true,"version":"supervisor-only"}}]`
	out, err := runDoctor(t, responses)
	if err == nil || !strings.Contains(out, "ready voters 1/3") || !strings.Contains(out, "without control") || !strings.Contains(out, "not caught up") {
		t.Fatalf("%v: %s", err, out)
	}
}

func TestDoctorReadFailure(t *testing.T) {
	responses := doctorCluster()
	responses["/v1/objects/Instance"] = ""
	out, err := runDoctor(t, responses, "-o", "json")
	var ae *api.Error
	if out != "" || !errors.As(err, &ae) || ae.Status != http.StatusUnauthorized || !strings.Contains(err.Error(), "instances") {
		t.Fatalf("%v: %s", err, out)
	}
	for _, args := range [][]string{{"-o", "yaml"}, {"extra"}} {
		if out, err := runDoctor(t, nil, args...); err == nil || out != "" {
			t.Errorf("accepted %q: %s", args, out)
		}
	}
}

func TestDoctorDomain(t *testing.T) {
	r := doctorCluster()
	r["/v1/status"] = `{"peers":["a:1","b:1","c:1"],"learners":["other:1"],"leader":"a:1","caught_up":true}`
	const nodes = `[
		{"kind":"Node","name":"a","labels":{"rack":"private-data"},"status":{"address":"a:1","ready":true}},
		{"kind":"Node","name":"b","labels":{"rack":"two"},"status":{"address":"b:1","ready":true}},
		{"kind":"Node","name":"c","labels":{"rack":"three"},"status":{"address":"c:1","ready":true}}]`
	r["/v1/objects/Node"] = nodes
	r["/v1/objects/Service"] = `[
		{"kind":"Service","name":"off","spec":{"replicas":0}},
		{"kind":"Service","name":"each","spec":{"every":true},"status":{"replicas":3,"ready":3,"updated":3}},
		{"kind":"Service","name":"db","spec":{"replicas":3,"minAvailable":2},"status":{"replicas":3,"ready":3,"updated":3}}]`
	var copies []string
	for _, node := range []string{"a", "b", "c"} {
		copies = append(copies, fmt.Sprintf(`{"kind":"Instance","name":"db-%s","owner":"Service/db","spec":{"desired":"run","node":"%s"},"status":{"phase":"running","ready":true,"readySince":"2020-01-01T00:00:00Z"}}`, node, node))
	}
	instances := "[" + strings.Join(copies, ",") + "]"
	r["/v1/objects/Instance"] = instances
	check := func(want ...doctorFinding) {
		t.Helper()
		out, err := runDoctor(t, r, "--failure-domain", "rack", "-o", "json")
		var report doctorReport
		if json.Unmarshal([]byte(out), &report) != nil || report.DomainCheck == nil || report.DomainCheck.Services != 1 || report.OK != (len(want) == 0) || (err == nil) != report.OK || !slices.Equal(report.Findings, want) {
			t.Fatalf("want %v, got %v: %s", want, err, out)
		}
	}
	check()
	raft := doctorFinding{"failure-domain", "Raft", "worst single loss leaves 1 ready, need 2"}
	db := doctorFinding{"failure-domain", "Service/db", raft.Detail}
	r["/v1/objects/Instance"] = strings.Replace(instances, `"node":"b"`, `"node":"a"`, 1)
	check(db)
	r["/v1/objects/Instance"] = instances
	r["/v1/objects/Node"] = strings.Replace(nodes, `"two"`, `"private-data"`, 1)
	check(raft, db)
	out, err := runDoctor(t, r, "--failure-domain=rack")
	if err == nil || !strings.Contains(out, "2 domains") || !strings.Contains(out, "failure-domain Service/db: "+db.Detail) {
		t.Fatalf("%v: %s", err, out)
	}
	if out, err := runDoctor(t, r); err != nil || strings.Contains(out, "domain") {
		t.Fatalf("unexpected default check %v: %s", err, out)
	}
	r["/v1/objects/Node"] = strings.Replace(nodes, `"two"`, `""`, 1)
	check(raft, db, doctorFinding{"failure-domain", "cluster", "ready nodes excluded for missing label: 1"})
	r["/v1/objects/Node"] = nodes
	r["/v1/objects/Job"] = `[{"kind":"Job","name":"update","status":{"phase":"running","maintenance":{"target":"a","stage":"update","instance":"update-a"}}}]`
	check(raft, db)
	r["/v1/objects/Job"] = strings.Replace(r["/v1/objects/Job"], `"status":`, `"spec":{"maintenance":{"dryRun":true}},"status":`, 1)
	check()
	r["/v1/status"] = strings.Replace(r["/v1/status"], `,"caught_up":true`, "", 1)
	check(doctorFinding{"readiness", "Raft", "cannot confirm answering server has caught up"})
	for _, args := range [][]string{{"--failure-domain="}, {"--failure-domain=rack=a"}, {"--failure-domain=rack", "--failure-domain=name"}} {
		if out, err := runDoctor(t, nil, args...); err == nil || out != "" {
			t.Errorf("accepted %q: %s", args, out)
		}
	}
}
