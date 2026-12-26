package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
)

func TestFleetUpgrade(t *testing.T) {
	calls := 0
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var req checkedApply
		if r.Method != "POST" || r.URL.Path != "/v1/apply-checked" || (r.URL.Query().Get("dry") == "1") != (calls == 1) || json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Objects) != 1 || req.Objects[0].Ref() != "Job/upgrade" {
			t.Fatal(r.URL)
		}
		if m, ok := req.Expect["Job/upgrade"]; !ok || m.UID != 0 || m.Version != 0 {
			t.Fatal("not create only")
		}
		fmt.Fprint(w, `[{"ref":"Job/upgrade","action":"created"}]`)
	})
	c := &api.Client{Addrs: []string{"https://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	args := strings.Fields("-job upgrade -version v2 -voters 3 -node b -node a")
	var out bytes.Buffer
	for _, extra := range []string{"-node b", "-version v1", "-window 1s", "-voters 2"} {
		if fleetUpgrade(t.Context(), &out, c, append(args, strings.Fields(extra)...)) == nil || calls != 0 {
			t.Fatal(extra)
		}
	}
	if err := fleetUpgrade(t.Context(), &out, c, args); err != nil || !strings.Contains(out.String(), "supervisorVersion") {
		t.Fatal(err, out.String())
	}
	if err := fleetUpgrade(t.Context(), &out, c, append(args, "-apply")); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
}

func TestUpgradeStatus(t *testing.T) {
	calls := 0
	body := `[
 {"kind":"Node","name":"c","status":{"ready":true,"version":"v1"}},
 {"kind":"Node","name":"b","status":{"ready":true,"version":"v2","supervisorVersion":"v1","installedVersion":"v2","idleUpgrade":"reports"}},
 {"kind":"Node","name":"a","status":{"ready":true,"version":"v1","supervisorVersion":"v1","installedVersion":"v1"}}]`
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.RequestURI() != "/v1/objects/Node" {
			t.Fatalf("%s %s", r.Method, r.URL)
		}
		fmt.Fprint(w, body)
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	run := func(args ...string) error { out.Reset(); return upgradeStatus(t.Context(), &out, c, args) }
	for _, args := range [][]string{nil, {"start"}, {"status", "node"}, {"status", "-o", "yaml"}} {
		if run(args...) == nil || calls != 0 {
			t.Fatal(args)
		}
	}
	if err := run("status"); err != nil {
		t.Fatal(err)
	}
	text := strings.Join(strings.Fields(out.String()), " ")
	if !strings.Contains(text, "a v1 v1 v1 - versions match b v2 v1 v2 reports waiting: status delivery c v1 - - - unknown process versions") {
		t.Fatal(text)
	}
	if err := run("status", "-o", "json"); err != nil {
		t.Fatal(err)
	}
	var rows []upgradeRow
	if json.Unmarshal(out.Bytes(), &rows) != nil || len(rows) != 3 || rows[1].Node != "b" || rows[1].Status != "waiting: status delivery" || rows[1].Supervisor != "v1" || rows[1].IdleUpgrade != "reports" || rows[2].Installed != "" {
		t.Fatal(out.String())
	}
	body = `[{"kind":"Node","name":"a","status":{"ready":true,"version":"v1","supervisorVersion":"v1","installedVersion":"v1","idleUpgrade":"manual","rescue":"consumed"}}]`
	if err := run("status"); err != nil || !strings.Contains(out.String(), "RESCUE") || !strings.Contains(strings.Join(strings.Fields(out.String()), " "), "manual versions match consumed") {
		t.Fatal(err, out.String())
	}
	if err := run("status", "-o", "json"); err != nil || json.Unmarshal(out.Bytes(), &rows) != nil || len(rows) != 1 || rows[0].Rescue != "consumed" {
		t.Fatal(err, out.String())
	}
	body = `[{"kind":"Service","name":"wrong"}]`
	if run("status") == nil || out.Len() != 0 {
		t.Fatal("invalid response accepted")
	}
}

func TestUpgradeObserver(t *testing.T) {
	calls := 0
	c := &api.Client{Token: "observer-v1.test", Addrs: []string{"https://cluster", "http://fallback"}}
	c.HTTP = &http.Client{Transport: handlerTransport{http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.RequestURI() != "/v1/upgrade/status" || r.Header.Get("Authorization") != "Bearer "+c.Token {
			t.Fatal("expected only a delegated upgrade read")
		}
		fmt.Fprintf(w, `[{"node":{"kind":"Node","name":"a","version":3,"status":{"ready":true,"version":"v2","supervisorVersion":"v2","installedVersion":"v2"}},"fresh":%t}]`, calls <= 2)
	})}}
	var out bytes.Buffer
	run := func(args ...string) error {
		out.Reset()
		return upgradeStatus(t.Context(), &out, c, append([]string{"status"}, args...))
	}
	if run() == nil || calls != 0 {
		t.Fatal("accepted insecure failover server")
	}
	c.Addrs = c.Addrs[:1]
	if err := run("-o", "json"); err != nil || !strings.Contains(out.String(), "versions match") || strings.Contains(out.String(), "atTarget") {
		t.Fatal("observer inventory", err)
	}
	if err := run("-target", "v2"); err != nil || !strings.Contains(out.String(), "at target") || calls != 2 {
		t.Fatal("observer target", err)
	}
	if err := run(); err != nil || !strings.Contains(out.String(), "waiting: fresh heartbeat") {
		t.Fatal("expected stale inventory without target failure", err)
	}
	if err := run("-target", "v2"); err == nil || !strings.Contains(out.String(), "waiting: fresh heartbeat") || calls != 4 {
		t.Fatal("stale observer target accepted or retried through Node list")
	}
}

func TestUpgradeTarget(t *testing.T) {
	const good = `{"node":{"kind":"Node","name":"a","version":3,"status":{"ready":true,"version":"v2","supervisorVersion":"v2","installedVersion":"v2"}},"fresh":true}`
	const old = `{"node":{"kind":"Node","name":"b","version":4,"status":{"ready":true,"version":"v1","supervisorVersion":"v1","installedVersion":"v1"}},"fresh":true}`
	body := `[` + old + `,` + good + `]`
	calls, code := 0, 200
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.RequestURI() != "/v1/upgrade/status" {
			t.Fatalf("%s %s", r.Method, r.URL)
		}
		w.WriteHeader(code)
		fmt.Fprint(w, body)
	})
	c := &api.Client{Addrs: []string{"http://cluster"}, HTTP: &http.Client{Transport: handlerTransport{h}}}
	var out bytes.Buffer
	run := func(args ...string) error {
		out.Reset()
		return upgradeStatus(t.Context(), &out, c, append([]string{"status"}, args...))
	}
	for _, args := range [][]string{{"-target", ""}, {"-target", "supervisor-only"}, {"-target", "v1\nv2"}, {"-target", "v1", "-target", "v2"}, {"-node", "a"}, {"-target", "v2", "-node", "a", "-node", "a"}, {"-target", "v2", "-node", "a/b"}} {
		if run(args...) == nil || calls != 0 {
			t.Fatal(args)
		}
	}
	if err := run("-target", "v2", "-node", "a"); err != nil || !strings.Contains(out.String(), "at target") || strings.Contains(out.String(), "v1") {
		t.Fatalf("selected: %v %s", err, &out)
	}
	if run("-target", "v2", "-o", "json") == nil {
		t.Fatal("old release passed")
	}
	var rows []upgradeRow
	if json.Unmarshal(out.Bytes(), &rows) != nil || len(rows) != 2 || rows[0].Node != "a" || rows[0].AtTarget == nil || !*rows[0].AtTarget ||
		rows[1].Target != "v2" || rows[1].AtTarget == nil || *rows[1].AtTarget || rows[1].Status != "waiting: different version" {
		t.Fatal(out.String())
	}
	if run("-target", "v2", "-node", "c", "-node", "a") == nil || !strings.Contains(out.String(), "missing node") {
		t.Fatal(out.String())
	}
	for _, tc := range []struct{ from, to, want string }{
		{`"fresh":true`, `"fresh":false`, "fresh heartbeat"},
		{`,"fresh":true`, ``, "fresh heartbeat"},
		{`"ready":true`, `"ready":false`, "offline"},
		{`"version":"v2"`, `"version":"v1"`, "control version"},
		{`"installedVersion":"v2"`, `"installedVersion":""`, "unknown installed"},
		{`"supervisorVersion":"v2"`, `"supervisorVersion":"v1","idleUpgrade":"reports"`, "status delivery"},
	} {
		body = `[` + strings.Replace(good, tc.from, tc.to, 1) + `]`
		if run("-target", "v2") == nil || !strings.Contains(out.String(), tc.want) {
			t.Fatalf("%s: %s", tc.want, &out)
		}
	}
	body = `[` + strings.ReplaceAll(old, "v1", "v2") + `,` + good + `]`
	if err := run("-target", "v2"); err != nil {
		t.Fatal(err)
	}
	for _, body = range []string{`[]`, `null`, `[null]`, `[` + good + `,` + good + `]`, strings.Replace(body, `"Node"`, `"Service"`, 1)} {
		if run("-target", "v2") == nil {
			t.Fatal("accepted missing or invalid report")
		}
	}
	code, body = 404, "private-error"
	if err := run("-target", "v2"); err == nil || !api.IsNotFound(err) || strings.Contains(err.Error(), body) || out.Len() != 0 {
		t.Fatal("expected failure on older server")
	}
}
