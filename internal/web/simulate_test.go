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
			{"kind":"Node","name":"a","labels":{"rack":"east"},"status":{"address":"a:1","ready":true,"runtimes":["exec"],"volumes":{"data":"/private"}}},
			{"kind":"Node","name":"b","labels":{"rack":"east"},"status":{"address":"b:1","ready":true,"runtimes":["exec"]}},
			{"kind":"Node","name":"c","labels":{"rack":""},"status":{"address":"c:1","ready":true,"runtimes":["exec"]}},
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
	want.DomainNodes, want.Unlabeled = []string{"a", "b"}, []string{"c", "d"}
	if got := run(`{"domain":"rack=east"}`); !reflect.DeepEqual(got, want) {
		t.Fatalf("domain loss: got %+v, want %+v", got, want)
	}
	// The same selection must see changed labels, not reuse stale node names.
	data["/v1/objects/Node"] = strings.Replace(data["/v1/objects/Node"], `"rack":"east"`, `"rack":"west"`, 1)
	if got := run(`{"domain":"rack=east"}`); got.ReadyVoters != 2 || !reflect.DeepEqual(got.DomainNodes, []string{"b"}) || !reflect.DeepEqual(got.Services, want.Services[1:]) {
		t.Fatalf("stale domain: %+v", got)
	}
	if w := postSimulation(h, `{"domain":"rack=gone"}`, origin, "application/json"); w.Code != 400 || !strings.Contains(w.Body.String(), "no nodes in that domain") {
		t.Fatalf("missing domain: %d %s", w.Code, w.Body)
	}
	// A missing voter still counts toward the majority. Losing a learner
	// doesn't change the number of votes or require any replacements.
	data["/v1/status"] = `{"peers":["a:1","b:1","absent:1"],"learners":["d:1"]}`
	want = lossReport{Voters: 3, ReadyVoters: 2, Quorum: 2, Services: []serviceLoss{}}
	if got := run(`{"nodes":["d"]}`); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	data["/v1/status"] = `{"peers":["a:1","b:1","absent:1"],"caught_up":true}`
	data["/v1/objects/Node"] = strings.ReplaceAll(data["/v1/objects/Node"], `"ready":true`, `"ready":true,"cpu":1000,"memory":500,"disk":500,"iops":100`)
	data["/v1/objects/Service"] = strings.Replace(data["/v1/objects/Service"], `"replicas":2`, `"replicas":2,"resources":{"cpu":600,"memory":150,"disk":300,"iops":75}`, 1)
	if got := run(`{"nodes":["c"]}`); got.Spare == nil || got.Spare.CPU != 80 || got.Spare.Memory != 90 ||
		got.Spare.Disk == nil || *got.Spare.Disk != 80 || got.Spare.IOPS == nil || *got.Spare.IOPS != 75 {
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

func TestSimulationWorstDomain(t *testing.T) {
	data := map[string]string{
		"/v1/status": `{"peers":["a:1","b:1","c:1"],"caught_up":true}`,
		"/v1/objects/Node": `[
 {"kind":"Node","name":"a","labels":{"rack":"private"},"status":{"address":"a:1","ready":true}},
 {"kind":"Node","name":"b","labels":{"rack":"two"},"status":{"address":"b:1","ready":true}},
 {"kind":"Node","name":"c","labels":{"rack":"three"},"status":{"address":"c:1","ready":true}},
 {"kind":"Node","name":"d","status":{"address":"d:1","ready":true}}]`,
		"/v1/objects/Service": `[{"kind":"Service","name":"db","spec":{"replicas":2,"minAvailable":2,"run":{"exec":"private"}}}]`,
		"/v1/objects/Instance": `[
 {"kind":"Instance","name":"db-1","owner":"Service/db","spec":{"node":"a","desired":"run"},"status":{"phase":"running","ready":true,"readySince":"2020-01-01T00:00:00Z"}},
 {"kind":"Instance","name":"db-2","owner":"Service/db","spec":{"node":"b","desired":"run"},"status":{"phase":"running","ready":true,"readySince":"2020-01-01T00:00:00Z"}}]`,
		"/v1/objects/Job": `[]`,
	}
	h := testHandler(func(r *http.Request) *http.Response {
		body, ok := data[r.URL.Path]
		if !ok || r.Method != "GET" {
			t.Fatalf("unexpected upstream %s %s", r.Method, r.URL)
		}
		return answer(200, body)
	})
	check := func(code int, want string) {
		t.Helper()
		w := postSimulation(h, `{"worstDomain":"rack"}`, origin, "application/json")
		body := strings.TrimSpace(w.Body.String())
		if w.Code != code || body != want {
			t.Fatalf("%d %s", w.Code, body)
		}
	}
	check(200, `{"domains":3,"unlabeled":1,"services":1,"risks":[{"object":"Service/db","remaining":1,"required":2}]}`)
	data["/v1/objects/Job"] = `[{"kind":"Job","name":"private","status":{"phase":"running","maintenance":{"target":"a","stage":"update","instance":"update-a"}}}]`
	check(200, `{"domains":3,"unlabeled":1,"services":1,"risks":[{"object":"Raft","remaining":1,"required":2},{"object":"Service/db","remaining":0,"required":2}]}`)
	data["/v1/objects/Job"] = `null`
	check(502, "Job list unavailable")
	data["/v1/status"] = `{"peers":["a:1"]}`
	check(502, "Raft voters unavailable")
}

func TestSimulationSpareView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const report = {voters:3, readyVoters:2, quorum:2, services:[], unplaced:0};
assert.match(lossSummary(report), /Spare capacity unknown/);
assert.match(lossSummary({...report,spare:{cpu:0,memory:42}}), /0% CPU .* 42% memory/);
assert.doesNotMatch(lossSummary({...report,readyVoters:1}), /Spare capacity/);
assert.match(lossSummary(report,20), /Minimum spare 20%: cannot verify/);
assert.match(lossSummary({...report,readyVoters:1},20), /cannot verify/);
assert.match(lossSummary({...report,unplaced:1},20), /cannot verify/);
for (const spare of [{cpu:19,memory:40},{cpu:40,memory:19}])
  assert.match(lossSummary({...report,spare},20), /Minimum spare 20%: below minimum/);
assert.match(lossSummary({...report,spare:{cpu:20,memory:20}},20), /Minimum spare 20%: met/);
assert.doesNotMatch(lossSummary({...report,spare:{cpu:0,memory:0}}), /Minimum spare/);
const storage = lossSummary({...report,spare:{cpu:0,memory:0,disk:20,iops:0}},0,20,1);
assert.match(storage, /20% disk .* 0% IOPS/);
assert.match(storage, /Minimum spare disk 20%: met/);
assert.match(storage, /Minimum spare IOPS 1%: below minimum/);
assert.match(lossSummary({...report,spare:{cpu:100,memory:100}},0,1), /Minimum spare disk 1%: cannot verify/);
`)
}

func TestSimulationDomainView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
state.Node = [{name:"a",labels:{rack:"east",zone:"",other:"<img>"},status:{os:"linux",arch:"arm64"}},
              {name:"b",labels:{rack:"east",os:"custom"},status:{os:"darwin"}}];
assert.deepEqual(lossDomains(state.Node),["arch=arm64","os=custom","os=linux","other=<img>","rack=east"]);
let run, checked = [], done = false;
const scenario = {querySelector:()=>checked[0],querySelectorAll:()=>checked};
const domain = {value:""}, minimum = {value:"",reportValidity(){return this.value !== "101"}};
const disk = {...minimum}, iops = {...minimum};
const impact = {before(b){run=b},replaceChildren(){this.innerHTML=""}};
const elements = {"#scenario":scenario,"#loss-domain":domain,"#minimum-spare":minimum,"#impact":impact,
  "#minimum-disk":disk,"#minimum-iops":iops,
  "#buttons":{replaceChildren(){},append(){}},"#title":{},"#fields":{},"#result":{}};
document.querySelector = s => elements[s];
document.createElement = () => ({});
dialog.open = true;
const calls = [];
api = async (path,body) => {
  calls.push([path,body]);
  if (body.worstDomain) return {domains:3,unlabeled:1,services:2,risks:[{object:"Service/<db>",remaining:1,required:2}]};
  return {voters:3,readyVoters:2,quorum:2,services:[],unplaced:0,spare:{cpu:30,memory:10},
          domainNodes:["b","c"],unlabeled:["<d>"]};
};
process.on("beforeExit", () => assert.ok(done));
(async () => {
  simulator();
  assert.doesNotMatch(elements["#fields"].innerHTML, /<img>/);
  assert.equal(run.disabled,true);
  checked = [{value:"a"}];
  scenario.onchange();
  assert.equal(run.disabled,false);
  domain.value = "rack=east";
  domain.onchange();
  assert.equal(scenario.hidden,true);
  minimum.value = "101";
  await run.onclick();
  assert.equal(calls.length,0);
  minimum.value = "20";
  disk.value = "101";
  await run.onclick();
  assert.equal(calls.length,0);
  disk.value = "50";
  iops.value = "30";
  const pending = run.onclick();
  assert.ok(domain.disabled && minimum.disabled && scenario.disabled && disk.disabled && iops.disabled);
  await pending;
  assert.deepEqual(calls,[["simulate",{domain:"rack=east"}]]);
  assert.match(impact.innerHTML,/Nodes in this domain: b, c.*not counted as lost: &#60;d&#62;.*below minimum/);
  assert.match(impact.innerHTML,/Minimum spare disk 50%: cannot verify.*Minimum spare IOPS 30%: cannot verify/);
  assert.ok(!domain.disabled && !minimum.disabled && !scenario.disabled && !disk.disabled && !iops.disabled);
  disk.oninput();
  assert.equal(impact.innerHTML,"");
  minimum.value = "";
  minimum.oninput();
  assert.equal(impact.innerHTML,"");
  domain.value = "";
  domain.onchange();
  assert.equal(scenario.hidden,false);
  await run.onclick();
  assert.deepEqual(calls[1],["simulate",{nodes:["a"]}]);
  assert.match(elements["#fields"].innerHTML,/Any one rack/);
  domain.value = "rack";
  minimum.value = "101";
  domain.onchange();
  assert.ok(minimum.disabled && disk.disabled && iops.disabled && scenario.hidden);
  await run.onclick();
  assert.deepEqual(calls[2],["simulate",{worstDomain:"rack"}]);
  assert.match(impact.innerHTML,/Quorum retained.*1 of 2 Services.*missing label: 1.*Service\/&#60;db&#62;.*1 ready, need 2/);
  assert.doesNotMatch(impact.innerHTML, /Minimum spare|<db>/);
  assert.ok(minimum.disabled && !domain.disabled);
  domain.value = "rack=east";
  domain.onchange();
  assert.ok(!minimum.disabled && !impact.innerHTML);
  assert.match(worstDomainSummary({domains:1,services:0,risks:[{object:"Raft",remaining:0,required:2}]}),/Quorum at risk: 0 ready, need 2/);
  assert.match(worstDomainSummary({domains:3,services:1,risks:null}),/0 of 1 Services/);
  done = true;
})();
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
	for _, body := range []string{
		`{}`, `{"nodes":[]}`, `{"nodes":["a","a"]}`, `{"nodes":["../x"]}`, `{"nodes":["a"],"reveal":true}`,
		`{"nodes":["a"],"domain":"rack=east"}`, `{"domain":""}`, `{"domain":"rack="}`, `{"domain":"=east"}`,
		`{"worstDomain":""}`, `{"worstDomain":"rack=east"}`, `{"worstDomain":"rack","nodes":[]}`, `{"worstDomain":"rack","domain":"rack=east"}`,
		`{"domain":"rack"}`, `{"domain":"!rack=east"}`, `{"domain":123}`, valid + valid, strings.Repeat(" ", 64<<10) + valid,
	} {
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
