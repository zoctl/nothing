package web

import "testing"

func TestIncidentTime(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const time = Date.parse("2026-07-01T09:00:00Z");
assert.equal(logTime("2026-07-01T10:00:00.123456789+01:00 log"),time+123);
assert.equal(logTime("2026-07-01T08:00:00.2-01:00"),time+200);
assert.equal(logTime("2026-07-01T09:00:00Z\tline"),time);
for (const bad of ["line", " 2026-07-01T09:00:00Z", "2026-07-01T09:00:00", "2026-02-29T12:00:00Z",
                   "2026-07-01T24:00:00Z", "2026-07-01T12:00:00Zsuffix", "2026-07-01T12:00:00+24:00"])
  assert.ok(Number.isNaN(logTime(bad)),bad);
`)
}

func TestIncidentTimeline(t *testing.T) {
	testViews(t, `
const assert = require("node:assert/strict");
const i = {kind:"Instance",name:"web-0",uid:5,owner:"Service/web",spec:{node:"a"}};
const location = {hash:"#Instance/web-0"};
objects = new Map([[ref(i),i],[i.owner,{uid:4}],["Node/a",{uid:3}]]);
const toggle = {dataset:{source:"Log"},checked:false};
const entries = ["Node","Event","Log","Log"].map(entry => ({dataset:{entry},hidden:false}));
const fields = {querySelectorAll:q => q === "input[data-source]" ? [toggle] : entries};
const elements = {"#fields":fields,"#source":{value:i.name},"#filter":{value:"keep"},"#task":{value:"proxy"},
  "#buttons":{replaceChildren(){}},"#title":{},"#lines":{},"#incident":{}};
document.querySelector = s => elements[s] || {};
dialog.open = true;
const time = "2026-07-01T09:00:03Z";
sample([{node:"a",usage:{time,cpuPercent:0,memUsed:4,memTotal:8,load:[0.123]}}]);
let calls = 0, reply, done = false;
process.on("beforeExit", () => assert.ok(done));
api = async (...args) => {
  assert.deepEqual(args,["events"]);
  calls++;
  return new Promise(resolve => reply = resolve);
};
const event = (object,uid,type) => ({time:"2026-07-01T09:00:02Z",object,uid,type,index:"9007199254740993",generation:"7"});
(async () => {
  // A pending fetch simulates an attached quiet task.
  stream(i.name);
  assert.equal(elements["#incident"].disabled,false);
  buffer = "keep too old\n" + "keep unmarked <svg>\n".repeat(198) + "filtered\n" +
    "2026-07-01T09:00:01Z keep <img>\n2026-07-01T10:00:04+01:00 keep latest\n";
  display();
  paused = true;
  buffer += "keep paused\n";
  display();
  const request = incident();
  assert.equal(calls,1);
  assert.equal(elements["#title"].textContent,"Incident timeline · web-0 · proxy");
  const old = logAbort;
  syncLogs();
  assert.equal(old.signal.aborted,false);
  objects.set(ref(i),{...i,uid:6});
  syncLogs();
  assert.equal(old.signal.aborted,true);
  assert.equal(selectedUID,6);
  assert.equal(elements["#lines"].textContent,"");
  usage.clear();
  reply([event(ref(i),"5","ready"),event(ref(i),"6","replacement"),
    event("Node/a","3","pressure"),event("Node/b","3","unrelated"),
    {...event(i.owner,"4","manualRollback"),approver:"<person>"},event(i.owner,"1","previous")]);
  await request;
  const html = fields.innerHTML;
  assert.match(html,/Instance\/web-0 · UID 5.*Service\/web · UID 4.*Node\/a · UID 3/);
  assert.match(html,/Logs without a recognized time \(198\).*keep unmarked &#60;svg&#62;/);
  assert.match(html,/Log \(200\).*Event \(3\).*Node \(1\)/);
  assert.match(html,/keep latest.*CPU 0% · Memory 50% · Load 0\.12.*ready.*pressure.*manualRollback by &#60;person&#62; · g7 · index 9007199254740993.*keep &#60;img&#62;/);
  assert.doesNotMatch(html,/too old|filtered|paused|replacement|unrelated|previous|<svg>|<img>|<person>/);
  toggle.onchange();
  assert.deepEqual(entries.map(x=>x.hidden),[false,false,true,true]);
  toggle.checked = true;
  toggle.onchange();
  assert.ok(entries.every(x=>!x.hidden));
  const stale = incident();
  modal("Other","unrelated report");
  reply([]);
  await stale;
  assert.equal(fields.innerHTML,"unrelated report");
  api = async () => {throw Error("private")};
  await incident();
  assert.match(fields.innerHTML,/Events unavailable/);
  assert.doesNotMatch(fields.innerHTML,/private/);
  closeLogs();
  assert.equal(elements["#incident"].disabled,true);
  objects.set(ref(i),{...i,uid:2**53});
  syncLogs();
  assert.equal(elements["#incident"].disabled,true);
  done = true;
})().catch(err=>{console.error(err);process.exitCode=1});
`)
}
