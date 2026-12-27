"use strict";

// Install the fixtures before app.js starts refreshing. No network fallback.
(() => {
  const time = "2026-01-01T00:00:00Z";
  const web = {kind:"Service", name:"web", uid:8, generation:2, version:42,
    spec:{replicas:1}, status:{ready:1,updated:1,replicas:1,generation:2},
    history:[{generation:1,spec:{replicas:2}}]};
  const event = {object:"Service/web", uid:"8", generation:"2", index:"40", type:"spec", time};
  const node = {kind:"Node", name:"a", uid:1, labels:{rack:"west"}, spec:{},
    status:{address:"a:1",ready:true,version:"v2",supervisorVersion:"v1"}};
  const inventory = {
    audit:true, history:true, gitset:"prod", backup:{findings:["Drill overdue"]},
    Node:[node], Service:[web], Secret:[{kind:"Secret",name:"db",spec:{}}],
    Instance:[{kind:"Instance",name:"web-1",uid:9,owner:event.object,
      spec:{node:"a",desired:"run"},status:{ready:true,phase:"running",tasks:{main:{}}}}],
    serviceInputs:{"Service/web":["Secret/db"]}, upgrades:{a:"waiting for idle"},
    top:[{node:"a",usage:{time,cpuPercent:3,memUsed:10,memTotal:100}}],
    raft:{leader:"a:1",peers:["a:1"],caught_up:true,term:1,commit:42,applied:42},
  };
  const reports = {
    state:inventory, events:[event], "detail/Service/web":web, "events/Service/web":[event],
    audit:{index:"9007199254740993",unavailableThrough:"38",records:[
      {...event,actor:"admin",action:"put"},
      {time,object:"Node/a",uid:"1",index:"42",actor:"worker/a",action:"status",generation:"1"}]},
    "history?hours=1":Object.fromEntries(["CPU","Disk","Memory","Load","Temperature","Read","Write","Receive","Send"].map(k=>[k,[]])),
    "history?group=pressure&hours=1":{end:3600,step:30,window:300,series:{cpu:[{metric:{instance:"a"},values:[[3600,"3"]]}]}},
    "report/explain/Service/web":{nodes:[{node:"a",rank:1}]},
    "report/rotation/Secret/db":{version:"2",consumers:[{instance:"Instance/web-1",detail:"Earlier version"}]},
    "git-drift":{gitset:"prod",commit:"a".repeat(40),matching:0,differences:[{object:"Service/web",result:"Changed"}],
      github:{repo:"org/deploy",base:"main",dir:"env"},canSubmit:true},
  };
  let failure;
  function fail(message) {
    failure ||= String(message);
    document.title = "FAIL: " + failure;
  }
  window.onerror = (message) => fail(message);
  window.onunhandledrejection = (e) => fail(e.reason);
  window.fetch = async (path, options = {}) => {
    if (path === "git-pr/preview" && options.method === "POST")
      return Response.json({headSHA:"b".repeat(40),ticket:"once"});
    if (path === "git-pr/submit" && options.method === "POST" && JSON.parse(options.body).ticket === "once")
      return Response.json({number:42});
    if (path === "simulate" && options.method === "POST" && options.body === '{"worstDomain":"rack"}')
      return Response.json({domains:1,unlabeled:0,services:1,risks:[
        {object:"Raft",remaining:0,required:1},{object:"Service/web",remaining:0,required:1}]});
    if (path === "simulate" && options.method === "POST" && options.body === '{"domain":"rack=west"}')
      return Response.json({voters:1,readyVoters:0,quorum:1,unplaced:1,services:[],domainNodes:["a"]});
    if (!options.method && path.startsWith("logs/web-1?")) return new Response(time + " probe failed\n");
    if (!options.method && Object.hasOwn(reports,path)) return Response.json(reports[path]);
    fail("Unexpected request: " + path);
    throw Error(failure);
  };

  const el = (selector) => document.querySelector(selector);
  function until(check, description) {
    if (check()) return Promise.resolve();
    return new Promise((resolve, reject) => {
      const observer = new MutationObserver(() => {
        if (!check()) return;
        observer.disconnect();
        clearTimeout(timer);
        resolve();
      });
      const timer = setTimeout(() => {
        observer.disconnect();
        reject(Error(description));
      }, 1000);
      observer.observe(document.body, {subtree:true, childList:true, attributes:true, characterData:true});
    });
  }
  async function click(selector) {
    const target = el(selector);
    if (!target?.getClientRects().length || target.disabled) throw Error("Cannot click " + selector);
    target.click();
    if (target.tagName === "A")
      await until(() => el("#view").dataset.route === target.hash.slice(1), "Navigation to " + target.hash);
  }
  function expect(selector, text) {
    return until(() => el(selector)?.textContent.includes(text), selector + " missing " + text);
  }
  const open = (name) => click(`#view [data-action="${name}"]`);
  const close = () => click("dialog[open] .close");
  async function run() {
    await expect("#view", "Drill overdue");
    await open("audit");
    await expect("#fields", "9007199254740993");
    await expect("#fields", "incomplete through index 38");
    el("#audit-filter").value = "worker";
    el("#audit-filter").dispatchEvent(new Event("input"));
    await expect("#audit-count", "1 of 1");
    await expect("#audit-rows", "worker/a");
    await click("#buttons button");
    await expect("#audit-count", "2 of 2");
    await close();
    await open("git-drift");
    await expect("#fields", "Changed");
    el("#topic").value = "work/web";
    el("#topic").dispatchEvent(new Event("input"));
    await expect("#buttons button", "Preview draft PR");
    await click("#buttons button");
    await expect("#fields", "Review work/web");
    await expect("#buttons button", "Create draft PR");
    await click("#buttons button");
    await expect('#fields a[href="https://github.com/org/deploy/pull/42"]', "org/deploy #42");
    await close();
    await open("simulate");
    el("#loss-domain").value = "rack";
    el("#loss-domain").dispatchEvent(new Event("change"));
    await click("#fields button.primary");
    await expect("#impact", "Quorum at risk");
    await expect('#impact a[href="#Service/web"]', "Service/web");
    el("#loss-domain").value = "rack=west";
    el("#loss-domain").dispatchEvent(new Event("change"));
    await click("#fields button.primary");
    await expect("#impact", "Quorum lost");
    await close();
    for (const kind of ["Pool", "Job"]) {
      await click(`nav a[href="#${kind}"]`);
      await click("#new");
      if (JSON.parse(el("#fields textarea").value).kind !== kind) throw Error("Create " + kind);
      await close();
    }
    await click('nav a[href="#Maintenance"]');
    await expect("#view", "Supervisor: v1");
    await click('a[href="#Node/a"]');
    await open("pressure");
    await expect("#fields", "3.00%");
    await close();
    await click('nav a[href="#Topology"]');
    await expect("#view", "Secret/db");
    await click('a[href="#Topology/Secret/db"]');
    await click('a[href="#Secret/db"]');
    await open("rotation");
    await expect("#fields", "Earlier version");
    await close();
    await click('nav a[href="#Service"]');
    await click('a[href="#Service/web"]');
    await open("audit");
    await expect("#audit-count", "1 of 1");
    await expect("#audit-rows", "admin");
    await close();
    await open("history");
    await expect("#fields", "g2 · Current");
    await expect("#buttons", "Review g1");
    await close();
    await open("explain");
    await expect("#fields", "Fits, rank 1");
    await close();
    await open("logs");
    await expect("#lines", "probe failed");
    await click("#incident");
    await expect('[data-entry="Log"]', "probe failed");
    await expect('[data-entry="Event"]', "Service/web");
    await expect('[data-entry="Node"]', "CPU");
    await expect('[data-entry="Audit"]', "Service/web · put by admin");
    await expect("#fields", "Audit may be incomplete through index 38");
    await click('[data-source="Audit"]');
    if (!el('[data-entry="Audit"]').hidden || el('[data-entry="Event"]').hidden) throw Error("audit filter");
    await click('[data-source="Log"]');
    if (!el('[data-entry="Log"]').hidden) throw Error("log filter");
    if (!failure) document.title = "PASS";
  }
  window.addEventListener("load", () => run().catch(fail));
})();