package web

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"

	"github.com/zoctl/nothing/internal/api"
	"github.com/zoctl/nothing/internal/diagnostic"
	"github.com/zoctl/nothing/internal/spec"
)

const origin = "https://ops.example.com"

type fake func(*http.Request) *http.Response

func (f fake) RoundTrip(r *http.Request) (*http.Response, error) { return f(r), nil }
func answer(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
}
func testHandler(f fake) http.Handler {
	return handler(&api.Client{Token: "dummy", Addrs: []string{"https://one.example.com", "https://two.example.com"}, HTTP: &http.Client{Transport: f}}, origin, Sources{})
}
func get(h http.Handler, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	return w
}

func TestBackupState(t *testing.T) {
	client := &api.Client{Addrs: []string{"https://one.example.com"}, HTTP: &http.Client{Transport: fake(func(r *http.Request) *http.Response {
		return answer(200, `[]`)
	})}}
	if strings.Contains(get(handler(client, origin, Sources{}), "/state").Body.String(), `"backup"`) {
		t.Fatal("unexpected backup check")
	}
	value := diagnostic.BackupStatus{Point: &diagnostic.BackupPoint{Index: 9007199254740993}, Findings: []string{}}
	h := handler(client, origin, Sources{Backup: func() diagnostic.BackupStatus { return value }})
	w := get(h, "/state")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"index":"9007199254740993"`) {
		t.Fatal(w.Body)
	}
	value = diagnostic.BackupStatus{Findings: []string{"report unavailable"}}
	w = get(h, "/state")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"backup":{"findings":["report unavailable"]}`) || !strings.Contains(w.Body.String(), `"Node":[]`) {
		t.Fatal(w.Body)
	}
}

func TestBackupView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
assert.doesNotMatch(overview(), /Backup drill report/);
state.backup = {findings:["<unavailable>"]};
assert.match(overview(), /Backup drill report.*&#60;unavailable&#62;.*No archive check/);
state.backup = {point:{index:"9007199254740993",started:"2026-01-01T00:00:00Z",kept:24,ageSeconds:120,maxAgeSeconds:60,drillSeconds:0.8,maxDrillSeconds:0.5},findings:["too old", "too slow"]};
assert.match(overview(), /too old.*too slow.*Age 120s \(limit 60s\).*9007199254740993.*24 kept.*Isolated drill 0.8s \(limit 0.5s\)/);
state.backup.point.maxDrillSeconds = undefined;
state.backup.findings = [];
assert.match(overview(), /Isolated drill 0.8s<\/span>/);
assert.doesNotMatch(overview(), /Replacement drill/);
state.backup.point.replacement = {index:"9007199254740991",ageSeconds:300,maxAgeSeconds:600,drillSeconds:1.5,voters:5,secretsResealed:2};
assert.match(overview(), /Replacement drill 1.5s.*9007199254740991.*Archive age 300s \(limit 600s\).*5 voters.*2 Secrets resealed/);
assert.doesNotMatch(overview(), /Seed boot/);
state.backup.point.replacement.seedBootSeconds = 0.5;
assert.match(overview(), /Seed boot and replication 0.5s/);
`)
}

func TestTopologyState(t *testing.T) {
	services := `[{"kind":"Service","name":"web","spec":{
		"run":{"args":["${secret.db.private}","${config.mode.private}"]},
		"env":{"private":"${secret.db.other}"},"volumes":[{"volume":"cache","path":"/private"}]}},
		{"kind":"Service","name":"idle","spec":{}}]`
	h := testHandler(func(r *http.Request) *http.Response {
		if r.Method != "GET" || r.URL.RawQuery != "" || strings.Contains(r.URL.Path, "/Secret/") || strings.Contains(r.URL.Path, "/Config/") {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
		}
		if r.URL.Path == "/v1/objects/Service" {
			return answer(200, services)
		}
		return answer(200, `[]`)
	})
	w := get(h, "/state")
	var s struct{ ServiceInputs json.RawMessage }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &s) != nil || string(s.ServiceInputs) != `{"Service/idle":[],"Service/web":["Config/mode","Secret/db","Volume/cache"]}` {
		t.Fatal("expected deduplicated object names only")
	}
	services = `[{"kind":"Service","name":"idle","spec":{"volumes":"private"}}]`
	w = get(h, "/state")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"Topology":"Service inputs unavailable"`) || strings.Contains(w.Body.String(), `"serviceInputs"`) {
		t.Fatal("expected explicit failure without stale edges")
	}
}

func TestTopologyView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const service = name => ({kind:"Service", name, generation:2, spec:{env:{private:"private"}}});
const inst = (name, node, phase, desired="run") => ({kind:"Instance", name, owner:"Service/web",
    spec:{node, desired, generation:1}, status:{phase, ready:true, message:"private"}});
state = {
  Service:[service("web"), service("next"), service("idle")],
  Route:[{kind:"Route", name:"split", spec:{service:"web", canaryService:"next"}}],
  Instance:[inst("web-1","a","running"), inst("web-2","b","running","stop"),
    inst("gone","a","lost"), {...inst("build","a","running"),owner:"Job/test"}],
  Node:[{kind:"Node",name:"a",status:{ready:true}}],
  Secret:[{kind:"Secret", name:"db",spec:{data:{private:"private"}}}],
  serviceInputs:{"Service/web":["Config/mode","Secret/db","Volume/<x>"],"Service/next":["Secret/db"],"Service/idle":[]},
  errors:{Config:"private"}
};
objects = new Map(kinds.flatMap(list).map(o => [ref(o), o]));
const location = {hash:"#Topology/Route/split"};
const fields = {"#find":{value:""},"#view":{dataset:{}},nav:{},"#errors":{}};
document.querySelector = s => fields[s];
document.querySelectorAll = () => [];
draw();
const paths = fields["#view"].innerHTML;
assert.match(fields.nav.innerHTML,/href="#Topology" class="current"/);
assert.match(paths,/2 service paths.*href="#Route\/split">Open details/);
assert.match(paths,/href="#Topology\/Route\/split" aria-current="true".*canary.*Service\/next/);
assert.match(paths,/primary.*Config\/mode.*unavailable.*Volume\/&#60;x&#62;.*Service\/web/);
assert.match(paths,/href="#Instance\/web-1".*g1 · ready.*Node\/a.*online.*stopping.*Node\/b.*not listed/);
assert.doesNotMatch(paths,/private|<x>|gone|idle|build|data-action/);
assert.match(topology("Secret/db"),/2 service paths/);
assert.match(topology("Node/a"),/1 service path.*Instance\/web-2/);
assert.match(topology("Config/mode"),/1 service path/);
assert.match(topology("Service/idle"),/None listed.*No active instances/);
assert.match(topology("<x>"),/&#60;x&#62;.*No matching/);
assert.match(detail(state.Service[0]),/href="#Topology\/Service\/web"/);
state.Instance = [];
state.errors.Instance = "failed";
location.hash = "#Topology";
draw();
assert.match(fields["#view"].innerHTML,/3 service paths.*Instances unavailable/);
assert.doesNotMatch(fields["#view"].innerHTML,/web-1|No active instances/);
`)
}

func TestMaintenanceView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const location = {hash:"#Maintenance"};
const fields = {"#find":{value:""}, "#view":{dataset:{}}, nav:{}, "#errors":{}};
document.querySelector = s => fields[s];
document.querySelectorAll = () => [];
const job = {kind:"Job", name:"patch", generation:2, version:5,
  spec:{maintenance:{nodes:["a","b"], dryRun:true}, run:{exec:"private"}},
  status:{phase:"running", maintenance:{stage:"preflight", target:"b", instance:"check",
    completed:["a"], until:"2026-10-10T02:00:00Z", bootID:"private"}}};
const check = {kind:"Instance", name:"check", owner:"Job/patch", spec:{generation:2, node:"a"}};
state = {Node:[{kind:"Node", name:"b", spec:{drain:true}},
    {kind:"Node", name:"a", spec:{unschedulable:true}, status:{ready:true, address:"leader", version:"v2",
      recoveryOnly:true, supervisorVersion:"v1", installedVersion:"<v2>", idleUpgrade:"reports"}}],
  upgrades:{a:"waiting: status delivery", b:"offline"}, raft:{leader:"leader"},
  Job:[job, {kind:"Job", name:"unrelated", spec:{}}, {...job, name:"old", version:8,
    status:{phase:"failed", message:"<error>", maintenance:{stage:"verify", target:"a", reboot:true}}}],
  Instance:[check]};
function view() {
  objects = new Map(kinds.flatMap(list).map(o => [ref(o),o]));
  draw();
  return fields["#view"].innerHTML;
}
const html = view();
assert.match(fields.nav.innerHTML, /href="#Maintenance" class="current"/);
assert.match(html, /href="#Job\/patch".*Dry run.*running.*1\/2 complete.*Window ends/);
assert.match(html, /Target .*href="#Node\/b".*preflight.*href="#Instance\/check".* on .*href="#Node\/a"/);
assert.match(html, /Job\/patch.*Finished maintenance jobs.*Job\/old.*failed.*verify.*reboot required.*&#60;error&#62;/);
assert.match(html, /Leader.*Cordoned.*Recovery only.*waiting: status delivery.*Control: v2.*Supervisor: v1.*Installed: &#60;v2&#62;.*Idle upgrade: reports/);
assert.match(html, /Draining.*offline.*Supervisor: unknown/);
assert.doesNotMatch(html, /private|<v2>|<error>|unrelated|data-action="(?!events|capacity)/);
check.spec.generation++;
assert.match(view(), /assignment unavailable/);
check.spec.generation--;
check.owner = "Job/old";
assert.doesNotMatch(view(), /href="#Instance\/check"/);
job.status.generation = 1;
assert.match(view(), /Job changed.*review status/);
assert.doesNotMatch(maintenanceJob(job), /Dry run|complete|preflight/);
job.status = {phase:"running", message:"waiting: minAvailable"};
assert.match(view(), /waiting: minAvailable/);
state = {errors:{Job:"failed", Node:"failed"}};
const partial = view();
assert.match(partial, /Maintenance jobs unavailable.*Nodes unavailable/);
assert.doesNotMatch(partial, /patch|No active|No nodes|status delivery/);
state = {Job:[], Node:[]};
assert.match(view(), /No active maintenance jobs listed.*No nodes listed/);
`)
}

func TestUpgradeState(t *testing.T) {
	h := testHandler(func(r *http.Request) *http.Response {
		if r.URL.Path == "/v1/objects/Node" {
			return answer(200, `[{"kind":"Node","name":"node-a","status":{"ready":true,"version":"v2","supervisorVersion":"v1","installedVersion":"v2","idleUpgrade":"assignments"}}]`)
		}
		return answer(200, `[]`)
	})
	w := get(h, "/state")
	var state struct{ Upgrades map[string]string }
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &state) != nil || state.Upgrades["node-a"] != "waiting: unfinished or lost assignments" {
		t.Fatal(w.Body)
	}
}

func testViews(t *testing.T, checks string) []byte {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	app, err := assets.ReadFile("app.js")
	if err != nil {
		t.Fatal(err)
	}
	// Run the embedded views without a browser, polling or network access.
	const setup = `"use strict";
const document = {querySelector: () => ({}), addEventListener() {}}, window = {};
const fetch = () => new Promise(() => {}), setInterval = () => {};
`
	cmd := exec.Command(node, "-")
	cmd.Stdin = strings.NewReader(setup + string(app) + checks)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	return out
}

func TestIncidentSamplesAcrossTopFailures(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const reading = (t, used) => ({node:"a",usage:{time:new Date(t*1000).toISOString(),
  cpuTotal:t, cpuBusy:t/2, memUsed:used, memTotal:100, load:[1],
  instances:[{name:"web",uid:1,cpu:t}]}});
sample([reading(6,95)]);
sample([reading(12,96)]);
sample([{node:"a",error:"offline"}]);
assert.equal(usage.get("a").error,"offline");
sample();
const saved = usage.get("a");
assert.equal(value("a","CPU"),null);
assert.equal(value("a","Memory"),null);
assert.equal(saved.instances,undefined);
assert.match(graphs("a"),/Memory .*<strong>n\/a<\/strong>.*Peak 96%/);
const snapshotHTML = () => incidentView({lines:[],refs:new Map(),recent:saved.recent},[]);
assert.match(snapshotHTML(),/Node \(2\).*CPU 50% · Memory 96% · Load 1\.00/);
sample([reading(30,20)]);
assert.equal(value("a","CPU"),null);
assert.equal(usage.get("a").instances[0].rate,undefined);
assert.deepEqual(usage.get("a").recent.Memory.map(v=>v[1]),[95,96,null,null,20]);
assert.doesNotMatch(snapshotHTML(),/Memory 20%/);
for(let j=0;j<120;j++) sample([]);
assert.equal(usage.has("a"),false);
`)
}

func TestVitalsGapsAndDiskAlerts(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
state.history = true;
draw = () => {};
const host = {kind:"Node",name:"a",status:{ready:true}};
const mount = (mountpoint,values) => ({metric:{instance:"a:9100",mountpoint},values});
let disk = [mount("/old",[[3630,"0"],[3660,"NaN"],[3690,"33"],[3750,"99"],[7170,"98"]])];
fetchOK = async () => ({headers:{get:key=>key === "X-Nothing-History-End" ? "7200" : null},json:async()=>({Disk:disk})});
(async () => {
  await loadHistory();
  assert.equal(value("a","Disk"),null);
  assert.doesNotMatch(issue(host) || "",/Disk/);
  const graph = graphs("a");
  assert.match(graph,/Disk \/old.*<strong>n\/a<\/strong>.*Peak 99%/);
  assert.match(graph,/M2\.5,.*M7\.5,.*M12\.5,.*M297\.5,/);
  assert.doesNotMatch(graph,/NaN|Infinity/);
  disk = [mount("/old",[[7170,"98"]]),mount("/new",[[7200,"0"]])];
  await loadHistory();
  assert.equal(value("a","Disk"),0);
  assert.match(tile(host),/title="\/new"/);
  disk = [mount("/new",[[7200,"91"]])];
  await loadHistory();
  assert.equal(issue(host),"Disk at 91%");
})();
`)
}

func TestRotationWithoutHeartbeatEvidence(t *testing.T) {
	h := testHandler(func(r *http.Request) *http.Response {
		switch r.URL.RequestURI() {
		case "/v1/status":
			return answer(200, `{"caught_up":true}`)
		case "/v1/objects/Secret/db":
			return answer(200, `{"kind":"Secret","name":"db","version":3,"spec":{"data":{"private":"private"}}}`)
		case "/v1/objects/Instance":
			return answer(200, `[{"kind":"Instance","name":"web","spec":{"node":"a","template":{"env":{"X":"${secret.db.private}"}}},
				"status":{"tasks":{"main":{"state":"running","secretVersions":{"db":3}}}}}]`)
		case "/v1/rotation/db/3":
			return answer(200, `{"name":"db","version":"2","current":1,"earlier":0,"unknown":0,"files":0}`)
		default:
			t.Fatalf("unexpected read %s", r.URL)
			return nil
		}
	})
	w := get(h, "/report/rotation/Secret/db")
	if w.Code != 200 || strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), `"counts"`) || !strings.Contains(w.Body.String(), "Last report: Same version") {
		t.Fatal("expected a redacted launch report without a claim of current use")
	}
}

func TestRepositoryView(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const repo = {kind:"Repository", name:"prod", spec:{url:"<private>", branch:"main", path:"env/prod", interval:"1m", mode:"sync", approvedCommit:"a".repeat(40)}};
const config = {kind:"Config", name:"included", labels:{gitset:"prod"}, spec:{}};
const other = {...config, name:"unrelated", labels:{gitset:"other"}};
objects = new Map([repo,config,other].map((o)=>[ref(o),o]));
assert.ok(kinds.includes("Repository"));
assert.match(rows([repo]), /main:env\/prod every 1m/);
const html=detail(repo);
assert.match(html,/Repositories/);
assert.match(html,/&#60;private&#62;/);
assert.match(html,/Approved commit <code>a{40}/);
assert.match(html,/included/);
assert.doesNotMatch(html,/unrelated|<private>/);
assert.match(detail(config),/#Repository\/prod/);
assert.doesNotMatch(detail(other),/Repository policy/);
`)
}

func TestCanaryRoute(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const host = {kind:"Node", name:"node-a", status:{version:"v2", supervisorVersion:"v1", installedVersion:"<v2>", idleUpgrade:"assignments", ready:true}};
state.upgrades = {"node-a":"waiting: unfinished or lost assignments"};
assert.match(rows([host]), /waiting: unfinished or lost assignments/);
assert.match(detail(host), /Supervisor: v1/);
assert.match(detail(host), /Installed: &#60;v2&#62;/);
assert.match(detail(host), /Idle upgrade: assignments/);
const rescued = {...host, spec:{unschedulable:true}, status:{...host.status, idleUpgrade:"manual", rescue:"consumed"}};
assert.match(issue(rescued), /rearm rescue/);
assert.match(detail(rescued), /Rescue: consumed/);
rescued.status.rescue = "deferred";
assert.match(issue(rescued), /checkpoint deferred/);
rescued.status.rescue = "sent";
assert.equal(issue(rescued), "Cordoned");
rescued.status.rescue = "<unknown>";
assert.match(detail(rescued), /Rescue: &#60;unknown&#62;/);
const primary = {kind: "Service", name: "web"};
const canary = {kind: "Service", name: "web-next"};
const split = {kind: "Route", name: "split", spec: {service: "web", canaryService: "web-next", canaryPercent: 10}};
const plain = {kind: "Route", name: "plain", spec: {service: "web"}};
state.Route = [split, plain];
objects.set(ref(primary), primary);
assert.equal(describe(plain)[0], "web");
assert.equal(issue(plain), "");
assert.doesNotMatch(detail(plain), /web-next/);
assert.match(rows([split]), /web \+ 10% web-next/);
assert.match(issue(split), /Canary Service not found: web-next/);
objects.set(ref(canary), canary);
assert.equal(issue(split), "");
assert.match(detail(split), /href="#Service\/web"/);
assert.match(detail(split), /href="#Service\/web-next">10% web-next/);
assert.match(detail(primary), /href="#Route\/split"/);
assert.match(detail(canary), /href="#Route\/split"/);
assert.doesNotMatch(detail(canary), /href="#Route\/plain"/);
const staged = {...split, generation: 3, spec: {...split.spec, canaryPercent: undefined, canarySteps: [{weight: 100}]}, status: {generation: 3, weight: 100, phase: "promoted"}};
assert.match(rows([staged]), /100% web-next \(promoted\)/);
staged.version = 41;
staged.status = {generation: 3, weight: 25, phase: "gated", awaiting: 100};
assert.match(detail(staged), /Promote to 100%/);
assert.match(rows([staged]), /25% web-next \(gated, approve 100%\)/);
staged.status.phase = "measuring";
assert.match(rows([staged]), /25% web-next \(measuring, approve 100%\)/);
assert.match(detail(staged), /Promote to 100%/);
staged.status.phase = "verifying";
assert.match(rows([staged]), /25% web-next \(verifying, approve 100%\)/);
assert.match(detail(staged), /Promote to 100%/);
staged.status.phase = "timed";
staged.status.deadline = "2026-02-10T01:05:00Z";
assert.match(detail(staged), /deadline 2026-02-10T01:05:00Z/);
assert.match(detail(staged), /Promote to 100%/);
staged.status.phase = "verifying";
staged.status.weight = 100;
staged.status.awaiting = 0;
assert.match(detail(staged), /100% web-next \(verifying\)/);
assert.doesNotMatch(detail(staged), /Promote to/);
staged.status.awaiting = 100;
staged.generation++;
assert.match(detail(staged), /0% web-next \(inactive\)/);
assert.doesNotMatch(detail(staged), /Promote to/);
objects.delete(ref(primary));
assert.equal(issue(plain), "Service not found");
objects.delete(ref(canary));
assert.match(issue(split), /Service not found; Canary Service not found: web-next/);
state.errors = {Service: "unavailable"};
assert.doesNotMatch(issue(split), /Canary Service not found/);
`)
}

func TestDeploymentTimeline(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const current = {kind:"Route",name:"split",uid:11,version:42,generation:2,labels:{gitset:"prod"},
  spec:{service:"web",canaryService:"next",canarySteps:[{}]},status:{phase:"gated",awaiting:50,weight:10,generation:2},
  history:[{generation:1,spec:{service:"<old>"}}]};
const event = {object:ref(current),uid:"11",generation:"2",index:"41",type:"canaryApproved",approver:"<ci>"};
const rowsInWindow = [
  {...event,uid:"1",type:"reused"}, {...event,object:"Service/web",type:"unrelated"},
  {...event,generation:"1",type:"created"}, event,
  {...event,index:"42",type:"canaryApprovalNeeded"}, {...event,index:"43",type:"later"},
];
assert.match(detail(current), /Deployment timeline/);
const web = {kind:"Service",name:"web",uid:11,version:42,generation:2,spec:{},
  status:{generation:1,guard:{uid:11,generation:1,result:"rolledBack"}}};
assert.match(detail(web), /Deployment timeline/);
assert.match(timeline(web,[{...event,object:"Service/web",type:"manualRollback",approver:""}]),/Waiting for status.*Guard for g1: rolledBack.*manualRollback/s);
assert.match(timeline({...current,status:{...current.status,reason:"<hold>"}},[]),/&#60;hold&#62;/);
assert.doesNotMatch(timeline({...current,generation:3,status:{...current.status,reason:"stale"}},[]),/stale/);
assert.match(detail({kind:"Config",name:"test",spec:{}}), /Revisions/);
const controls = new Map(), buttons = {replaceChildren(){controls.clear()}, append(b){controls.set(b.textContent,b)}};
const fields = {}, title = {}, result = {}, location = {hash:"#Route/split"};
document.querySelector = s => ({"#fields":fields,"#title":title,"#result":result,"#buttons":buttons})[s];
document.createElement = () => ({});
dialog.open = true;
objects.set(ref(current), {...current, version:39});
let completed = false;
process.on("beforeExit", () => assert.ok(completed));
(async () => {
  let response = current, sent, unavailable = false;
  api = async (path,body) => {
    if (path === "detail/Route/split") return response;
    if (path === "events/Route/split") {
      if (unavailable) throw Error("private-error");
      return rowsInWindow;
    }
    assert.equal(path,"change");
    sent = body;
    return {};
  };
  const click = label => controls.get(label).onclick();
  await action("history");
  assert.match(fields.innerHTML,/Version 42.*g2 · Current.*canaryApprovalNeeded.*canaryApproved by &#60;ci&#62;.*g1.*created.*&#60;old&#62;/s);
  assert.doesNotMatch(fields.innerHTML,/reused|unrelated|later|<old>|<ci>/);
  await click("Review g1");
  assert.match(fields.innerHTML,/migrations.*pauses sync.*Current spec.*Restore this spec/s);
  assert.equal(sent,undefined);
  objects.get(ref(current)).version = 43;
  await click("Roll back");
  assert.deepEqual(sent,{action:"rollback",kind:"Route",name:"split",uid:11,version:42,generation:1});
  unavailable = true;
  await action("history");
  assert.match(fields.innerHTML,/Events unavailable/);
  assert.doesNotMatch(fields.innerHTML,/private-error/);
  await click("Promote to 50%");
  await click("Confirm 50%");
  assert.deepEqual(sent,{action:"promote",kind:"Route",name:"split",version:42,weight:50});
  reviewPromotion({...current,status:{...current.status,phase:"timed",deadline:"2026-02-10T01:05:00Z",awaiting:100}});
  assert.match(fields.innerHTML,/deadline at 2026-02-10T01:05:00Z/);
  reviewPromotion({...current,status:{...current.status,phase:"verifying",awaiting:100}});
  assert.match(fields.innerHTML,/HTTP checks can still roll the Route back at 100%/);
  await click("Confirm 100%");
  assert.deepEqual(sent,{action:"promote",kind:"Route",name:"split",version:42,weight:100});
  for (const bad of [{uid:12},{version:2**53}]) {
    response = {...current,...bad};
    await action("history");
    assert.deepEqual([...controls.keys()],["Refresh"]);
  }
  let finish;
  api = async path => path.startsWith("events/") ? [] : new Promise(resolve => finish = resolve);
  const stale = action("history");
  modal("Other", "unchanged");
  finish(current);
  await stale;
  assert.equal(fields.innerHTML,"unchanged");
  assert.equal(controls.size,0);
  completed = true;
})().catch(err => {console.error(err); process.exitCode = 1});
`)
}

func TestReviewedRollback(t *testing.T) {
	a := change{Action: "rollback", Kind: "Service", Name: "web", UID: 11, Version: 42, Generation: 1}
	if method, path, body, err := a.request(); err != nil || method != "POST" || path != "/v1/objects/Service/web/restore/11/42/1" || body != nil {
		t.Fatal(method, path, err)
	}
	for i := range 4 {
		b := a
		switch i {
		case 0:
			b.UID = 0
		case 1:
			b.Version = 0
		case 2:
			b.Generation = 0
		case 3:
			b.Kind = "Secret"
		}
		if _, _, _, err := b.request(); err == nil {
			t.Fatal("accepted", b)
		}
	}
}

func TestCanaryPromotion(t *testing.T) {
	a := change{Kind: "Route", Name: "split", Action: "promote", Version: 41, Weight: 100}
	method, path, body, err := a.request()
	if err != nil || method != "POST" || path != "/v1/routes/split/promote/41/100" || body != nil {
		t.Fatal(method, path, err)
	}
	for _, b := range []change{{Kind: "Route", Name: "split", Action: "promote", Weight: 100}, {Kind: "Route", Name: "split", Action: "promote", Version: 41}, {Kind: "Service", Name: "split", Action: "promote", Version: 41, Weight: 100}} {
		if _, _, _, err := b.request(); err == nil {
			t.Fatal("accepted", b)
		}
	}
}

func TestWebBoundary(t *testing.T) {
	h := testHandler(func(r *http.Request) *http.Response {
		t.Errorf("unexpected upstream %s", r.URL)
		return answer(500, "")
	})
	for _, p := range []string{"/", "/style.css", "/app.js"} {
		w := get(h, p)
		if w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" || !strings.Contains(w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'") || w.Body.Len() == 0 {
			t.Fatal(p, w.Code)
		}
	}
	for _, p := range []string{"/v1/watch", "/v1/objects/Secret/demo?reveal=1", "/detail/Node/x%2fy", "/logs/..%2fsecret", "/change"} {
		if get(h, p).Code < 400 {
			t.Fatal(p)
		}
	}
	for _, o := range []string{"", "https://wrong.example.com", origin} {
		r := httptest.NewRequest("POST", "/change", strings.NewReader(`{"action":"start","kind":"Schedule","name":"test"}`))
		r.Header.Set("Origin", o)
		if o != origin {
			r.Header.Set("Content-Type", "application/json")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 403 {
			t.Fatal(w.Code)
		}
	}
	for _, p := range []string{"127.0.0.1:8080", "@abstract", "relative"} {
		if Serve(context.Background(), &api.Client{Token: "dummy", Addrs: []string{"test"}}, p, origin, Sources{}) == nil {
			t.Fatal(p)
		}
	}
}
func TestStateAndFollow(t *testing.T) {
	h := testHandler(func(r *http.Request) *http.Response {
		if r.Header.Get("Authorization") != "Bearer dummy" || r.URL.Query().Has("reveal") {
			t.Error("credentials or query")
		}
		switch r.URL.Path {
		case "/v1/top":
			return answer(500, `{"error":"offline"}`)
		case "/v1/objects/Secret/sample":
			return answer(200, `{"kind":"Secret","name":"sample"}`)
		case "/v1/instances/demo/logs":
			if q := r.URL.Query(); q.Get("follow") != "1" || q.Get("lines") != "100" || q.Get("run") != "side" {
				t.Error(q)
			}
			return answer(200, "line\n")
		}
		return answer(200, `[]`)
	})
	w := get(h, "/state")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "offline") || !strings.Contains(w.Body.String(), `"Node":[]`) {
		t.Fatal(w.Body)
	}
	if get(h, "/detail/Secret/sample?reveal=1").Code != 200 {
		t.Fatal("secret metadata")
	}
	w = get(h, "/logs/demo?run=side&reveal=1")
	if !w.Flushed || w.Body.String() != "line\n" {
		t.Fatal(w.Body)
	}
}

func TestHistory(t *testing.T) {
	client := &http.Client{Transport: fake(func(r *http.Request) *http.Response {
		q := r.URL.Query()
		if r.URL.Path != "/metrics/api/v1/query_range" || r.Header.Get("Authorization") != "" || q.Get("step") != "180" || q.Get("query") == "arbitrary" {
			t.Error(r.URL)
		}
		if q.Get("query") == expressions["CPU"] {
			return answer(200, `{"status":"success","data":{"result":[{"metric":{"instance":"worker"},"values":[[1,"33"]]}]}}`)
		}
		return answer(503, "offline")
	})}
	h := metricsHandler("https://example.com/metrics/", client)
	if get(h, "/history?hours=72").Code != 404 {
		t.Fatal("unbounded range")
	}
	w := get(h, "/history?hours=6&query=arbitrary")
	if w.Code != 200 || w.Header().Get("X-Nothing-History-End") == "" || !strings.Contains(w.Body.String(), `"CPU"`) || strings.Contains(w.Body.String(), `"Disk"`) {
		t.Fatal(w.Body)
	}
}

func TestIdleStream(t *testing.T) {
	w := httptest.NewRecorder()
	f := &stream{ResponseWriter: w}
	f.open()
	if !w.Flushed || w.Body.Len() != 0 {
		t.Fatal("expected headers only")
	}
	if _, err := f.Write([]byte("later")); err != nil || w.Body.String() != "later" {
		t.Fatal(err, w.Body)
	}
}

func TestCreateExamples(t *testing.T) {
	out := testViews(t, `
const assert = require("node:assert/strict");
const examples = {};
for (const kind of kinds) {
  examples[kind] = exampleObject(kind);
  assert.deepEqual(exampleObject(kind + "/existing"), examples[kind]);
}
for (const path of ["", "Topology/Job/demo", "Node", "Instance", "Run", "Secret", "constructor"])
  assert.deepEqual(exampleObject(path), examples.Service);
console.log(JSON.stringify(examples));
`)
	var examples map[string]json.RawMessage
	if err := json.Unmarshal(out, &examples); err != nil {
		t.Fatal(err)
	}
	for _, kind := range spec.Applied {
		if kind == spec.KindSecret {
			continue
		}
		_, _, body, err := (change{Action: "preview", Document: string(examples[kind])}).request()
		if err != nil {
			t.Errorf("%s example: %v", kind, err)
		} else if got := body.(*spec.Object).Kind; got != kind {
			t.Errorf("%s example creates a %s", kind, got)
		}
	}
}

func TestEditorRoundTrip(t *testing.T) {
	const doc = `{"kind":"Service","name":"demo","labels":{"group":"blue"},"spec":{"replicas":0,"run":{"exec":"/bin/example"}}}`
	_, _, body, err := (change{Action: "preview", Document: doc}).request()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	o, err := spec.ParseJSON(data)
	if err != nil || o.Ref() != "Service/demo" || o.Labels["group"] != "blue" || !strings.Contains(string(o.Spec), `"replicas":0`) {
		t.Fatal(o, err)
	}
}
func TestEditsAndNoReplay(t *testing.T) {
	const doc = "kind: Service\nname: demo\nspec:\n  run: {exec: /bin/example}\n"
	for _, a := range []change{{Action: "apply", Document: doc + "---\n" + doc}, {Action: "apply", Document: doc, Kind: "Service", Name: "other", Generation: 1}, {Action: "apply", Document: "kind: Secret\nname: demo\nspec: {}"}, {Action: "delete", Kind: "Secret", Name: "demo"}, {Action: "start", Kind: "Workflow", Name: "x/.."}, {Action: "save", Kind: "Instance", Name: "x"}} {
		if _, _, _, err := a.request(); err == nil {
			t.Fatal(a.Action)
		}
	}
	for _, tt := range []struct {
		a    change
		path string
	}{{change{Action: "preview", Kind: "Service", Name: "demo", Generation: 3, Document: doc}, "/v1/apply?generation=3&dry=1"}, {change{Action: "apply", Document: doc}, "/v1/apply?generation=0"}, {change{Action: "save", Kind: "Node", Name: "demo"}, "/v1/nodes/demo/spec"}, {change{Action: "start", Kind: "Schedule", Name: "demo"}, "/v1/schedules/demo/run"}} {
		calls := 0
		h := testHandler(func(r *http.Request) *http.Response {
			calls++
			if r.URL.RequestURI() != tt.path {
				t.Error(r.URL)
			}
			return answer(503, `{"error":"unavailable"}`)
		})
		data, _ := json.Marshal(tt.a)
		r := httptest.NewRequest("POST", "/change", strings.NewReader(string(data)))
		r.Header.Set("Origin", origin)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if calls != 1 || w.Code != 503 {
			t.Fatal(calls, w.Code, w.Body)
		}
	}
}
