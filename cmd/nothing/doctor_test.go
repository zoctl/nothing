package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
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

func diagnosticClient(t *testing.T, responses map[string]string) *api.Client {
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
	return &api.Client{Addrs: []string{"http://cluster"}, Token: "private-data", HTTP: &http.Client{Transport: handlerTransport{h}}}
}

func runDiagnostic(t *testing.T, responses map[string]string, cmd string, args ...string) (string, error) {
	t.Helper()
	c := diagnosticClient(t, responses)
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

func TestDoctorRescue(t *testing.T) {
	for state, want := range map[string]string{"sent": "", "waiting": "first supervisor checkpoint", "deferred": "checkpoint deferred or stale", "consumed": "drain and restart", "private-data": ""} {
		responses := doctorCluster()
		const path = "/v1/objects/Node"
		responses[path] = strings.Replace(responses[path], `"address":"a:1"`, `"address":"a:1","rescue":"`+state+`"`, 1)
		out, err := runDoctor(t, responses, "-o", "json")
		var report doctorReport
		if json.Unmarshal([]byte(out), &report) != nil || (err == nil) != (want == "") || report.OK != (want == "") {
			t.Fatalf("%s: %v %s", state, err, out)
		}
		if want != "" && (len(report.Findings) != 1 || report.Findings[0].Check != "rescue" || report.Findings[0].Object != "Node/a" || !strings.Contains(report.Findings[0].Detail, want)) {
			t.Fatal(out)
		}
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

func TestDoctorCanaries(t *testing.T) {
	r := doctorCluster()
	r["/v1/objects/Service"] = `[
		{"kind":"Service","name":"web","uid":1,"generation":3,"status":{"generation":3,"replicas":1,"ready":1,"updated":1}},
		{"kind":"Service","name":"next","uid":2,"generation":1,"status":{"generation":1,"replicas":1,"ready":1,"updated":1}}]`
	const path = "/v1/objects/Route"
	const plan = `{"kind":"Route","name":"split","generation":4,
		"spec":{"service":"web","canaryService":"next",
			"canarySteps":[{"weight":5,"observe":"1m"},{"weight":100,"manual":true,"observe":"1m"}],
			"canaryMetrics":{"progressDeadline":"10m"}},
		"status":{"generation":4,"primary":{"uid":1,"generation":3},"canary":{"uid":2,"generation":1},
			"reason":"private-data","backends":"private-data",`
	const fixed = `{"kind":"Route","name":"fixed","spec":{"canaryService":"other","canaryPercent":10}}`
	const gate = `"phase":"timed","deadline":"2099-01-01T00:00:00Z","weight":5,"awaiting":100}}`
	const promoted = `"phase":"promoted","deadline":"2001-01-01T00:00:00Z","weight":100}}`
	r[path] = "[" + fixed + "," + plan + gate + "," + strings.Replace(plan, `"split"`, `"done"`, 1) + promoted + "]"
	out, err := runDoctor(t, r, "--canaries")
	if err != nil || !strings.Contains(out, "canaries: 2 staged, 1 promoted, 1 awaiting approval") {
		t.Fatalf("%s: %v", out, err)
	}
	for _, tc := range []struct{ row, want string }{
		{plan + `"phase":"timed","deadline":"2099-01-01T00:00:00Z","weight":100}}`, ""},
		{plan + `"phase":"timed","deadline":"2001-01-01T00:00:00Z","weight":100}}`, "progress deadline reached at 100% committed weight"},
		{plan + `"phase":"timed"}}`, "missing progress deadline"},
		{plan + `"phase":"rolledBack"}}`, "plan rolled back to 0% committed weight"},
		{plan + `"phase":"private-data"}}`, "no active status for this plan"},
		{strings.Replace(plan, `"generation":4`, `"generation":5`, 1) + gate, "no active status for this plan"},
		{strings.Replace(plan, `"generation":3`, `"generation":2`, 1) + gate, "primary Service missing or revision changed"},
		{strings.Replace(plan, `"uid":2`, `"uid":9`, 1) + promoted, "canary Service missing or revision changed"},
		{strings.Replace(plan, `"next"`, `"absent"`, 1) + gate, "canary Service missing or revision changed"},
	} {
		r[path] = "[" + tc.row + "]"
		out, err := runDoctor(t, r, "--canaries", "-o", "json")
		var report doctorReport
		var want []doctorFinding
		if tc.want != "" {
			want = []doctorFinding{{"canary", "Route/split", tc.want}}
		}
		if (err == nil) != (tc.want == "") || json.Unmarshal([]byte(out), &report) != nil || report.Canaries == nil || report.Canaries.Staged != 1 || !slices.Equal(report.Findings, want) {
			t.Errorf("want %q: %s %v", tc.want, out, err)
		}
	}
	// A changed primary can hold traffic on an expired plan. Report both.
	r[path] = "[" + strings.Replace(plan, `"generation":3`, `"generation":2`, 1) + strings.Replace(gate, "2099-", "2001-", 1) + "]"
	out, err = runDoctor(t, r, "--canaries")
	if err == nil || !strings.Contains(out, "canary Route/split: progress deadline reached at 5%") || !strings.Contains(out, "canary Route/split: primary Service missing") {
		t.Fatal(out, err)
	}
	r[path] = "[]"
	r["/v1/status"] = `{"peers":["a:1"],"leader":"a:1"}`
	if out, err := runDoctor(t, r, "--canaries"); err == nil || !strings.Contains(out, "cannot confirm answering server") {
		t.Fatal(out, err)
	}
	r[path] = ""
	if out, err := runDoctor(t, r, "--canaries"); err == nil || out != "" || !strings.Contains(err.Error(), "routes") {
		t.Fatal(out, err)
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

func doctorDNSCluster() map[string]string {
	r := doctorCluster()
	r["/v1/objects/Node"] = strings.Replace(r["/v1/objects/Node"], `"address":"a:1"`, `"address":"a:1","ip":"10.0.0.12"`, 1)
	// A scale-only generation change doesn't invalidate a matching role probe.
	r["/v1/objects/Service"] = `[{"kind":"Service","name":"pg","uid":10,"generation":2,"spec":{"replicas":1,"roles":{"primary":{"http":"/primary"}}},"status":{"generation":2,"replicas":1,"ready":1,"updated":1}}]`
	r["/v1/objects/Instance"] = `[{"kind":"Instance","name":"pg-0","uid":11,"owner":"Service/pg","spec":{"generation":1,"node":"a","desired":"run","template":{"roles":{"primary":{"http":"/primary"}}}},"status":{"phase":"running","ready":true,"roles":["primary"]}}]`
	return r
}

func TestDoctorDNS(t *testing.T) {
	args := []string{"--dns-role=Primary.pg.Cluster.Example.", "-authority=10.0.0.1:5354", "-resolver=10.0.0.53:53", "-resolver=10.0.0.54:53"}
	const name = "primary.pg.cluster.example"
	current := []netip.Addr{netip.MustParseAddr("10.0.0.12")}
	old := []netip.Addr{netip.MustParseAddr("10.0.0.11")}
	run := func(jsonOutput bool, answers ...[]netip.Addr) (string, error) {
		t.Helper()
		var out bytes.Buffer
		var calls int
		endpoints := []string{"10.0.0.1:5354", "10.0.0.53:53", "10.0.0.54:53", "10.0.0.1:5354"}
		probe := func(_ context.Context, addr netip.AddrPort, n string, aa bool) ([]netip.Addr, error) {
			if n != name || calls >= len(endpoints) || addr.String() != endpoints[calls] || aa != (addr.Port() == 5354) {
				t.Fatalf("unexpected probe %d %s %s aa=%t", calls, addr, n, aa)
			}
			answer := answers[calls]
			calls++
			if answer == nil {
				return nil, errors.New("private-data")
			}
			return answer, nil
		}
		flags := args
		if jsonOutput {
			flags = append(flags, "-o=json")
		}
		err := doctorWithProbe(t.Context(), &out, diagnosticClient(t, doctorDNSCluster()), flags, probe)
		if calls != len(endpoints) || strings.Contains(out.String(), "10.0.0.") || strings.Contains(out.String()+fmt.Sprint(err), "private-data") {
			t.Fatal("unexpected probe count or sensitive output")
		}
		return out.String(), err
	}
	out, err := run(true, current, current, current, current)
	var got doctorReport
	if err != nil || json.Unmarshal([]byte(out), &got) != nil || !got.OK || got.DNS == nil || *got.DNS != (roleReport{name, 2, 2}) {
		t.Fatalf("healthy: %s %v", out, err)
	}
	out, err = run(true, old, old, old, old)
	if err == nil || json.Unmarshal([]byte(out), &got) != nil || got.OK || got.DNS == nil || got.DNS.Matched != 0 || len(got.Findings) != 4 {
		t.Fatalf("stale agreement: %s %v", out, err)
	}
	out, err = run(true, []netip.Addr{old[0], current[0]}, current, current, current)
	if err == nil || json.Unmarshal([]byte(out), &got) != nil || got.OK || got.DNS == nil || got.DNS.Matched != 2 || len(got.Findings) != 1 {
		t.Fatalf("extra authority address: %s %v", out, err)
	}
	out, err = run(false, current, nil, current, old)
	if err == nil || !strings.Contains(out, "1/2 resolvers") || !strings.Contains(out, "dns Service/pg: resolver 1 lookup failed") || !strings.Contains(out, "authority recheck answer differs") {
		t.Fatalf("partial: %s %v", out, err)
	}
}

func TestDoctorDNSNoProbe(t *testing.T) {
	const role = "--dns-role=primary.pg.nothing"
	const resolver = "-resolver=10.0.0.53:53"
	for _, args := range [][]string{{role}, {role, role, resolver}, {resolver}, {"-authority=10.0.0.1:53"},
		{resolver, "--dns-role=primary.pg"}, {resolver, "--dns-role=primary.node.nothing"}, {resolver, "--dns-role=primary.pg..example"}} {
		if out, err := runDoctor(t, nil, args...); err == nil || out != "" {
			t.Errorf("accepted %v", args)
		}
	}
	probe := func(context.Context, netip.AddrPort, string, bool) ([]netip.Addr, error) {
		t.Fatal("probed without a verified holder")
		return nil, nil
	}
	const inst = "/v1/objects/Instance"
	for _, tc := range []struct{ path, from, to, finding string }{
		{"/v1/status", `,"caught_up":true`, ``, "cannot verify role"},
		{"/v1/status", `"caught_up":true`, `"caught_up":false`, "cannot verify role"},
		{"/v1/objects/Node", "10.0.0.12", "0.0.0.0", "no usable node address"},
		{"/v1/objects/Service", "primary", "secondary", "not configured"},
		{inst, `"node":"a"`, `"node":"missing"`, "no ready node"},
		{inst, `"ready":true`, `"ready":false`, "missing or ambiguous"},
		{inst, `"desired":"run"`, `"desired":"stop"`, "missing or ambiguous"},
		{inst, `["primary"]`, `["secondary"]`, "missing or ambiguous"},
		{inst, `"uid":11`, `"uid":9`, "unconfirmed role holder"},
		{inst, `/primary`, `/private-data`, "unconfirmed role holder"},
		{inst, `"roles":{"primary":{"http":"/primary"}}`, `"roles":{}`, "unconfirmed role holder"},
		{"/v1/objects/Node", `"version":"v1"`, `"version":"supervisor-only"`, "unconfirmed role holder"},
		{inst, "pg-0", "primary", "missing or ambiguous"},
		{inst, `[`, `[{"kind":"Instance","name":"pg-1","owner":"Service/pg","spec":{"node":"a","desired":"run"},"status":{"phase":"running","ready":true,"roles":["primary"]}},`, "missing or ambiguous"},
	} {
		responses := doctorDNSCluster()
		responses[tc.path] = strings.Replace(responses[tc.path], tc.from, tc.to, 1)
		var out bytes.Buffer
		err := doctorWithProbe(t.Context(), &out, diagnosticClient(t, responses), []string{role, resolver}, probe)
		if strings.Contains(out.String()+fmt.Sprint(err), "private-data") {
			t.Fatal("leaked probe path")
		}
		if err == nil || !strings.Contains(out.String(), tc.finding) {
			t.Fatalf("want %s, got %s %v", tc.finding, &out, err)
		}
	}
}
