package web

import (
	"net/http"
	"strings"
	"testing"
)

func TestReports(t *testing.T) {
	data := map[string]string{
		"/v1/status":                      `{"caught_up":true}`,
		"/v1/objects/Node":                `[{"kind":"Node","name":"a","status":{"ready":true,"runtimes":["exec"],"cpu":1000}}]`,
		"/v1/objects/Service":             `[{"kind":"Service","name":"web","spec":{"roles":{"primary":{"http":"/private"}},"resources":{"cpu":850},"run":{"exec":"private","args":["${secret.cred.private}"]}},"status":{"message":"no node fits: private"}}]`,
		"/v1/objects/Instance":            `[{"kind":"Instance","name":"web-1","owner":"Service/web","spec":{"node":"a","desired":"run","template":{"resources":{"cpu":400}}}}]`,
		"/v1/objects/Job":                 `[{"kind":"Job","name":"build","spec":{"run":{"exec":"private"}}}]`,
		"/v1/objects/Route":               `[{"kind":"Route","name":"plain","spec":{"service":"web"}}]`,
		"/v1/events":                      `[]`,
		"/v1/events?object=Service%2Fweb": `[{"index":9007199254740993,"uid":9007199254740991,"generation":2,"object":"Service/web","type":"spec","extra":"private"}]`,
	}
	h := testHandler(func(r *http.Request) *http.Response {
		body, ok := data[r.URL.RequestURI()]
		if !ok || r.Method != "GET" || r.Header.Get("Authorization") != "Bearer dummy" {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL)
		}
		if body == "" {
			return answer(403, `{"error":"private"}`)
		}
		return answer(200, body)
	})
	check := func(path string, code int, want ...string) {
		t.Helper()
		w := get(h, path)
		text := w.Body.String()
		if w.Code != code || w.Header().Get("Cache-Control") != "no-store" || strings.Contains(text, "private") || strings.Contains(text, "dummy") {
			t.Fatalf("%s: unexpected status %d or unsafe response", path, w.Code)
		}
		for _, s := range want {
			if !strings.Contains(text, s) {
				t.Errorf("%s: missing %q in %s", path, s, text)
			}
		}
	}
	check("/report/capacity", 200, `"reservedCPU":400`)
	check("/report/why-pending", 200, "no node fits; see nothing explain service web")
	check("/report/explain/Service/web", 200, "short by 250 millicores", `"roles":[{"role":"primary","ready":0,"unconfirmed":0}]`)
	check("/report/explain/Job/build", 200, `"rank":1`)
	check("/report/explain/Instance/web-1", 200, "assigned to a")
	check("/report/dependencies/Service/web?reveal=1", 200, "Secret/cred", "Route/plain")
	check("/events?object=Secret/other", 200, "[]")
	check("/events/Service/web?reveal=1", 200, `"index":"9007199254740993"`, `"uid":"9007199254740991"`, `"generation":"2"`)
	data["/v1/events"] = `[{"object":"Raft/cluster","type":"leaderElected","term":9007199254740993,"memberID":"9007199254740995"}]`
	check("/events", 200, `"term":"9007199254740993"`, `"memberID":"9007199254740995"`)
	data["/v1/events"] = ""
	check("/events", 502, "unavailable")
	data["/v1/objects/Instance"] = "null"
	check("/report/capacity", 502, "could not read instances")
	data["/v1/objects/Instance"] = ""
	check("/report/why-pending", 403, "could not read instances")
	data["/v1/status"] = `{"caught_up":false}`
	check("/report/capacity", 502, "not caught up")
	clear(data)
	for _, path := range []string{"/report/explain", "/report/capacity/Service/web", "/report/explain/Secret/data", "/report/dependencies/Job/build", "/report/explain/Service/name%2fextra", "/report/delete/Job/build", "/events/Other/demo", "/events/Service/x%2fy"} {
		check(path, 404)
	}
}

func TestRotationReport(t *testing.T) {
	const path = "/report/rotation/Secret/db?reveal=1"
	secret := `{"kind":"Secret","name":"db","version":9007199254740993,"labels":{"private":"private"},"spec":{"data":{"private":"private"}}}`
	instances := `[
	  {"kind":"Instance","name":"z","spec":{"node":"a","template":{"env":{"X":"${secret.db.private}"},"sidecars":[{"name":"helper"}]}},
	   "status":{"tasks":{"main":{"state":"running","secretVersions":{"db":9007199254740992,"private":1}},"helper":{"state":"running"}}}},
	  {"kind":"Instance","name":"a","spec":{"node":"b","template":{"run":{"args":["${secret.db.private}"]},"sidecars":[{"name":"side","exec":"${secret.db.private}"}],"files":[{"content":"${secret.db.private}"}]}},
	   "status":{"message":"private","tasks":{"main":{"state":"running","secretVersions":{"db":9007199254740993}},"side":{"state":"exited","secretVersions":{"db":987}}}}},
	  {"kind":"Instance","name":"private","spec":{"template":{"run":{"args":["$${secret.db.private}","${config.db.private}","${secret.other.private}"]}}}},
	  {"kind":"Instance","name":"private-done","spec":{"template":{"run":{"exec":"${secret.db.private}"}}},"status":{"phase":"succeeded"}}
	]`
	h := testHandler(func(r *http.Request) *http.Response {
		if r.Method != "GET" {
			t.Fatal("unexpected write")
		}
		switch r.URL.RequestURI() {
		case "/v1/status":
			return answer(200, `{"caught_up":true}`)
		case "/v1/objects/Secret/db":
			if secret == "" {
				return answer(403, `{"error":"private"}`)
			}
			return answer(200, secret)
		case "/v1/objects/Instance":
			return answer(200, instances)
		case "/v1/rotation/db/9007199254740993":
			return answer(200, `{"name":"db","version":"9007199254740993","current":0,"earlier":1,"unknown":3,"files":1}`)
		case "/v1/rotation/db/1":
			return answer(200, `{"name":"db","version":"1","current":0,"earlier":0,"unknown":4,"files":1}`)
		default:
			t.Fatalf("unexpected rotation read %s", r.URL)
		}
		return nil
	})
	check := func(path string, code int) string {
		t.Helper()
		w := get(h, path)
		text := w.Body.String()
		if w.Code != code || strings.Contains(text, "private") || strings.Contains(text, "987") || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("unexpected rotation response (%d)", w.Code)
		}
		return text
	}
	text := check(path, 200)
	for _, want := range []string{`"unknown":3`, `"launch":"9007199254740992"`, "Same version", "Earlier version", "Launch version unknown", "Not reported running", "File reference"} {
		if strings.Count(text, want) != 1 {
			t.Errorf("expected one %s", want)
		}
	}
	if strings.Count(text, `"instance":`) != 5 || strings.Index(text, "Instance/a") > strings.Index(text, "Instance/z") {
		t.Fatal("wrong consumer list")
	}
	secret = `{"kind":"Secret","name":"db","version":1}`
	if strings.Count(check(path, 200), "Newer than this read") != 2 {
		t.Fatal("ignored skew between reads")
	}
	secret = `{"kind":"Secret","name":"wrong","version":1}`
	check(path, 502)
	secret = ""
	check(path, 403)
	check("/report/rotation/Config/db", 404)
	check("/report/rotation/Secret/x%2fy", 404)
}

func TestReportViews(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const web = {kind:"Service",name:"web",spec:{}}, worker = {kind:"Node",name:"a"};
objects.set(ref(web),web);
objects.set(ref(worker),worker);
assert.match(overview(), /Cluster events.*Pending work.*Capacity/);
assert.match(detail(web), /Explain placement.*Dependencies.*Events/);
assert.doesNotMatch(detail(worker), /Explain placement|Dependencies/);
assert.match(detail({kind:"Secret",name:"db",spec:{}}), /Check rotation/);
assert.doesNotMatch(detail(web), /Check rotation/);
const rotation = rotationView({version:"9007199254740993",consumers:[{instance:"Instance/<x>",node:"a",task:"<side>",launch:"9007199254740992",detail:"Earlier version"}]});
assert.match(rotation,/9007199254740993.*Instance\/&#60;x&#62;.*href="#Node\/a".*&#60;side&#62;.*9007199254740992.*Earlier version/);
assert.match(rotationView({version:"2",consumers:[]}), /No references/);
const tracked = {...web,labels:{gitset:"<prod>"},gitCommit:"abc<def>"};
assert.match(detail(tracked), /Git set &#60;prod&#62;.*Commit <code>abc&#60;def&#62;/);
assert.match(detail({...tracked,gitCommit:"",gitHold:true}), /No recorded commit.*Rollback paused sync/);
assert.doesNotMatch(detail(web), /Git set/);
assert.match(placementView({roles:[{role:"<replica>",ready:2,unconfirmed:1}]}),/Role &#60;replica&#62;.*2 ready.*warn.*1 unconfirmed/);
const fit=placementView({detail:"one additional replica",nodes:[{node:"a",rank:1},{node:"b",rejected:"<reason>",hint:"<hint>"},{node:"c",assigned:true}]});
assert.match(fit,/href="#Node\/a".*Fits, rank 1.*&#60;reason&#62;.*&#60;hint&#62;.*Already assigned/);
assert.match(capacityView([{node:"a",reservedCPU:10,cpu:0,reservedMemory:4,memory:512,freeDynamicPorts:0,reservedForMaintenance:true}]),/maintenance.*10\/\? mCPU.*4\/512 MiB.*0 ports/);
assert.match(capacityView([{node:"a",pressure:["diskPressure=high","cpuPressure=clear"]}]), /diskPressure=high, cpuPressure=clear/);
assert.match(capacityView([{node:"a",disk:2048,reservedDisk:512,iops:90,reservedIOPS:70}]), /512\/2048 MiB disk.*70\/90 IOPS/);
assert.match(pendingView([{object:"Service/web",detail:"<wait>"}]),/href="#Service\/web".*&#60;wait&#62;/);
assert.match(dependenciesView({inputs:["Volume/<disk>"],primaryFor:[],canaryFor:[]}),/Volume\/&#60;disk&#62;/);
const historyRows = [{object:"Service/web",type:"deleted",uid:"1"},{object:"Service/web",type:"created",uid:"9007199254740993"}];
assert.match(eventView(historyRows),/created.*UID 9007199254740993.*deleted.*UID 1/);
assert.match(eventView([{object:"Route/demo",type:"canaryApproved",approver:"<ci>"}]), /canaryApproved by &#60;ci&#62;/);
const restart = {object:"Instance/web-1",uid:"5",time:"2026-03-02T00:00:00Z",type:"restarted",decision:"liveness",node:"<a>"};
assert.match(eventView([restart]), /restarted · liveness · Node\/&#60;a&#62;/);
assert.match(incidentView({lines:[],refs:new Map([[restart.object,restart.uid]])},[restart]), /restarted · liveness · Node\/&#60;a&#62;/);
const election = eventView([{object:"Raft/cluster",type:"leaderElected",term:"4",memberID:"9007199254740995"}]);
assert.match(election, /leaderElected.*Term 4 · Member 9007199254740995/);
assert.doesNotMatch(election, /· UID |href=/);
assert.match(eventView([]),/No matching/);
// A slow answer (or failure) from a closed dialog must not replace another report.
const fields = {}, buttons = {replaceChildren(){}, append(){}}, title = {}, result = {};
document.querySelector = (s) => ({"#fields":fields,"#buttons":buttons,"#title":title,"#result":result})[s];
document.createElement = () => ({});
dialog.open = true;
const location = {hash:"#Service/web"};
(async () => {
  let finish;
  api = (path) => {
    if(path === "report/explain/Service/web") return new Promise((resolve) => finish = resolve);
    assert.equal(path,"events/Service/web");
    return historyRows;
  };
  const slow = action("explain");
  await action("events");
  finish({detail:"stale"});
  await slow;
  assert.match(fields.innerHTML,/UID 9007199254740993/);
  assert.doesNotMatch(fields.innerHTML,/stale/);
  api = () => {throw Error("<unavailable>")};
  await action("explain");
  assert.equal(fields.textContent, "<unavailable>");
})().catch((err) => { console.error(err); process.exitCode = 1; });
`)
}
