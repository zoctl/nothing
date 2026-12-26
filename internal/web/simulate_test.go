package web

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func postSimulation(h http.Handler, body, from, contentType string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "/simulate", strings.NewReader(body))
	r.Header.Set("Origin", from)
	r.Header.Set("Content-Type", contentType)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestSimulateLoss(t *testing.T) {
	data := map[string]string{
		"/v1/status": `{"peers":["a:1","b:1","c:1"],"learners":["d:1"]}`,
		"/v1/objects/Node": `[
			{"kind":"Node","name":"a","status":{"address":"a:1","ready":true,"runtimes":["exec"],"volumes":{"data":"/private"}}},
			{"kind":"Node","name":"b","status":{"address":"b:1","ready":true,"runtimes":["exec"]}},
			{"kind":"Node","name":"c","status":{"address":"c:1","ready":true,"runtimes":["exec"]}},
			{"kind":"Node","name":"d","status":{"address":"d:1","ready":true,"runtimes":["exec"]}}]`,
		"/v1/objects/Service": `[
			{"kind":"Service","name":"web","spec":{"replicas":2,"minAvailable":2,"run":{"exec":"private"}}},
			{"kind":"Service","name":"db","spec":{"run":{"exec":"db"},"volumes":[{"volume":"data","path":"/private"}]}}]`,
		"/v1/objects/Instance": `[
			{"kind":"Instance","name":"db-1","owner":"Service/db","spec":{"node":"a","desired":"run","template":{"volumes":[{"volume":"data","path":"/private"}]}}},
			{"kind":"Instance","name":"web-1","owner":"Service/web","spec":{"node":"b","desired":"run"}},
			{"kind":"Instance","name":"web-2","owner":"Service/web","spec":{"node":"c","desired":"run"},"status":{"ready":true,"readySince":"2020-01-01T00:00:00Z"}}]`,
	}
	h := testHandler(func(r *http.Request) *http.Response {
		body, ok := data[r.URL.RequestURI()]
		if !ok || r.Method != "GET" || r.Header.Get("Authorization") != "Bearer dummy" {
			t.Fatalf("unexpected upstream %s %s", r.Method, r.URL)
		}
		return answer(200, body)
	})
	run := func(body string) lossReport {
		t.Helper()
		w := postSimulation(h, body, origin, "application/json")
		var out lossReport
		if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(w.Body.Bytes(), &out) != nil {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		for _, marker := range []string{"dummy", "private", "spec", "a:1"} {
			if strings.Contains(w.Body.String(), marker) {
				t.Fatalf("unexpected data in report: %s", marker)
			}
		}
		return out
	}
	want := lossReport{Voters: 3, ReadyVoters: 1, Quorum: 2, Unplaced: 1, Services: []serviceLoss{
		{Name: "db", Lost: 1, Volumes: []string{"a/data"}, Unplaced: 1, Reason: "no node fits: 2 no volume data"},
		{Name: "web", Lost: 1, Ready: 1, MinAvailable: 2, Placed: []string{"d"}},
	}}
	if got := run(`{"nodes":["b","a"]}`); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	// A missing voter still counts toward the majority. Losing a learner
	// doesn't change the number of votes or require any replacements.
	data["/v1/status"] = `{"peers":["a:1","b:1","absent:1"],"learners":["d:1"]}`
	want = lossReport{Voters: 3, ReadyVoters: 2, Quorum: 2, Services: []serviceLoss{}}
	if got := run(`{"nodes":["d"]}`); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	data["/v1/status"] = `{"peers":["a:1","b:1","absent:1"],"caught_up":true}`
	data["/v1/objects/Node"] = strings.ReplaceAll(data["/v1/objects/Node"], `"ready":true`, `"ready":true,"cpu":1000,"memory":500`)
	data["/v1/objects/Service"] = strings.Replace(data["/v1/objects/Service"], `"replicas":2`, `"replicas":2,"resources":{"cpu":600,"memory":150}`, 1)
	if got := run(`{"nodes":["c"]}`); got.Spare == nil || got.Spare.CPU != 80 || got.Spare.Memory != 90 {
		t.Fatalf("missing replacement: %+v", got.Spare)
	}
	if got := run(`{"nodes":["b"]}`); got.Spare != nil {
		t.Fatalf("spare without quorum: %+v", got.Spare)
	}
	data["/v1/objects/Node"] = strings.Replace(data["/v1/objects/Node"], `"address":"b:1"`, `"address":"b:1","version":"supervisor-only"`, 1)
	if got := run(`{"nodes":["d"]}`); got.ReadyVoters != 1 {
		t.Fatalf("counted a supervisor without control: %+v", got)
	}
}

func TestSimulationSpareView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const report = {voters:3, readyVoters:2, quorum:2, services:[], unplaced:0};
assert.match(lossSummary(report), /Spare capacity unknown/);
assert.match(lossSummary({...report,spare:{cpu:0,memory:42}}), /0% CPU .* 42% memory/);
assert.doesNotMatch(lossSummary({...report,readyVoters:1}), /Spare capacity/);
`)
}

func TestSimulationBoundary(t *testing.T) {
	h := testHandler(func(r *http.Request) *http.Response {
		t.Fatalf("unexpected upstream %s", r.URL)
		return nil
	})
	const valid = `{"nodes":["a"]}`
	if get(h, "/simulate").Code != 405 {
		t.Fatal("expected POST only")
	}
	for _, from := range []string{"", "https://wrong.example.com"} {
		if postSimulation(h, valid, from, "application/json").Code != 403 {
			t.Fatal("accepted wrong origin")
		}
	}
	if postSimulation(h, valid, origin, "text/plain").Code != 403 {
		t.Fatal("accepted wrong content type")
	}
	for _, body := range []string{`{}`, `{"nodes":[]}`, `{"nodes":["a","a"]}`, `{"nodes":["../x"]}`, `{"nodes":["a"],"reveal":true}`, valid + valid, strings.Repeat(" ", 64<<10) + valid} {
		if w := postSimulation(h, body, origin, "application/json"); w.Code != 400 {
			t.Fatalf("invalid request: %d", w.Code)
		}
	}
}

func TestSimulationRejectsIncompleteState(t *testing.T) {
	const nodes = `[{"kind":"Node","name":"a","status":{"ready":true,"address":"a:1"}}]`
	for _, tc := range []struct {
		nodes, status, message string
		code                   int
	}{
		{`[]`, `{}`, "unknown node", 400},
		{nodes, `{}`, "Raft voters unavailable", 502},
		{nodes, `{"peers":["a:1"],"caught_up":false}`, "Raft voters unavailable", 502},
		{nodes, `{"peers":["a:1","a:1"]}`, "invalid Raft voters", 502},
		{`[{"kind":"Node","name":"a","status":{"ready":true,"address":"a:1"}}, {"kind":"Node","name":"b","status":{"ready":true,"address":"a:1"}}]`, `{"peers":["a:1"]}`, "multiple ready nodes", 502},
		{nodes, `{"peers":["a:1"]}`, "Instance list unavailable", 502},
	} {
		h := testHandler(func(r *http.Request) *http.Response {
			switch r.URL.RequestURI() {
			case "/v1/objects/Node":
				return answer(200, tc.nodes)
			case "/v1/status":
				return answer(200, tc.status)
			case "/v1/objects/Service":
				return answer(200, `[]`)
			case "/v1/objects/Instance":
				return answer(500, `{"error":"private upstream error"}`)
			}
			t.Fatalf("unexpected upstream %s", r.URL)
			return nil
		})
		w := postSimulation(h, `{"nodes":["a"]}`, origin, "application/json")
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.message) || strings.Contains(w.Body.String(), "private") {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
	}
}
