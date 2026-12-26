package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDoctorRoleCounts(t *testing.T) {
	r := doctorCluster()
	const probes = `{"primary":{"http":"/private-data"},"streaming":{"http":"/streaming"}}`
	r["/v1/objects/Service"] = `[{"kind":"Service","name":"pg","uid":10,"generation":2,"spec":{"replicas":3,"roles":` + probes + `},"status":{"generation":2,"replicas":3,"updated":3,"ready":3}}]`
	const instance = `{"kind":"Instance","name":"pg-1","uid":11,"owner":"Service/pg","spec":{"generation":1,"desired":"run","node":"a","template":{"roles":` + probes + `}},"status":{"phase":"running","ready":true,"roles":["primary"],"message":"private-data"}}`
	replica := strings.NewReplacer("pg-1", "pg-2", `"uid":11`, `"uid":12`, `["primary"]`, `["streaming","streaming"]`).Replace(instance)
	// Counting is by instance, even for co-located replicas, and the same
	// probe still counts after a scale-only generation change.
	const path = "/v1/objects/Instance"
	r[path] = `[` + instance + `,` + replica + `,` + strings.NewReplacer("pg-2", "pg-3", `"uid":12`, `"uid":13`).Replace(replica) + `]`
	args := []string{"--role-count", "streaming.pg=2", "--role-count", "primary.pg=1"}
	out, err := runDoctor(t, r, args...)
	if err != nil || !strings.Contains(out, "role streaming.pg: 2 ready\nrole primary.pg: 1 ready") {
		t.Fatal(err, out)
	}
	out, err = runDoctor(t, r, append(args, "-o", "json")...)
	var report doctorReport
	if err != nil || json.Unmarshal([]byte(out), &report) != nil || !report.OK || len(report.Roles) != 2 || report.Roles[0].Expected != 2 || report.Roles[0].Ready != 2 || report.Roles[0].Service != "pg" || !report.Roles[0].Defined {
		t.Fatal(err, out)
	}
	out, err = runDiagnostic(t, r, "explain", "service", "pg")
	if err != nil || !strings.Contains(out, "role primary: 1 ready, 0 unconfirmed\n  role streaming: 2 ready, 0 unconfirmed") {
		t.Fatal(err, out)
	}
	for _, arg := range []string{"primary.pg=0", "streaming.pg=3", "unknown.pg=0", "primary.other=0"} {
		if out, err := runDoctor(t, r, "--role-count", arg); err == nil || !strings.Contains(out, "role Service/") {
			t.Fatal(arg, err, out)
		}
	}
	for _, tc := range []struct{ from, to, want string }{
		{`"node":"a"`, `"node":"gone"`, "0 ready, 1 unconfirmed"},
		{`"uid":11`, `"uid":9`, "0 ready, 1 unconfirmed"},
		{`/private-data`, `/other`, "0 ready, 1 unconfirmed"},
		{`"ready":true`, `"ready":false`, "0 ready, 0 unconfirmed"},
		{`"running"`, `"pending"`, "0 ready, 0 unconfirmed"},
		{`"run"`, `"stop"`, "0 ready, 0 unconfirmed"},
		{`Service/pg`, `Service/other`, "0 ready, 0 unconfirmed"},
	} {
		r[path] = `[` + strings.Replace(instance, tc.from, tc.to, 1) + `]`
		if out, err := runDoctor(t, r, "--role-count", "primary.pg=1"); err == nil || !strings.Contains(out, tc.want) {
			t.Error(tc, err, out)
		}
	}
	r[path] = `[` + instance + `,` + strings.NewReplacer("pg-1", "pg-4", `"uid":11`, `"uid":14`, `"node":"a"`, `"node":"b"`).Replace(instance) + `]`
	for _, status := range []string{`"ready":false`, `"ready":true,"version":"supervisor-only"`, `"ready":true`} {
		r["/v1/objects/Node"] = `[{"kind":"Node","name":"a","status":{"ready":true,"address":"a:1"}},{"kind":"Node","name":"b","status":{` + status + `}}]`
		want := "1 ready, 1 unconfirmed"
		if status == `"ready":true` {
			want = "2 ready, 0 unconfirmed"
		}
		if out, err := runDoctor(t, r, "--role-count", "primary.pg=1"); err == nil || !strings.Contains(out, want) {
			t.Error(err, out)
		}
	}
	if out, err := runDoctor(t, r, "--role-count", "streaming.pg=0"); err != nil || !strings.Contains(out, "streaming.pg: 0 ready") {
		t.Fatal(err, out)
	}
	r["/v1/status"] = `{"peers":["a:1"],"leader":"a:1"}`
	if out, err := runDoctor(t, r, "--role-count", "primary.pg=2"); err == nil || !strings.Contains(out, "cannot confirm") {
		t.Fatal(err, out)
	}
}

func TestDoctorRoleCountFlags(t *testing.T) {
	for _, arg := range []string{"", "primary", "primary.pg", "primary.pg=-1", "Primary.pg=1", "primary.pg.nothing=1", "primary.=1", ".pg=2", "primary.pg=2147483648", "primary.pg=1"} {
		if out, err := runDoctor(t, nil, "--role-count", "primary.pg=1", "--role-count", arg); err == nil || out != "" {
			t.Fatal(arg, out, err)
		}
	}
}
