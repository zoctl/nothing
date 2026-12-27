"use strict";
const $ = (s) => document.querySelector(s),
  esc = (s) =>
    String(s ?? "").replace(/[&<>"']/g, (c) => "&#" + c.charCodeAt(0) + ";"),
  json = (v) => JSON.stringify(v, null, 2),
  ref = (o) => o.kind + "/" + o.name;
const plural = (k) => k === "Repository" ? "Repositories" : k + "s";
const kinds = [
    "Node",
    "Service",
    "Instance",
    "Job",
    "Schedule",
    "Workflow",
    "Run",
    "Route",
    "Pool",
    "Repository",
    "Config",
    "Secret",
  ],
  exampleSpecs = {
    Service: { replicas: 0, run: { exec: "/bin/example" } },
    Job: { run: { exec: "echo hello" } },
    Workflow: {
      jobs: {
        first: { run: { exec: "echo first" } },
        second: { needs: ["first"], run: { exec: "echo second" } },
      },
    },
    Schedule: {
      cron: "0 9 * * *",
      zone: "UTC",
      suspend: true,
      job: { run: { exec: "echo hello" } },
    },
    Route: { host: "app.example.com", service: "example" },
    Pool: {
      labels: { pool: "example" },
      min: 0,
      max: 0,
      node: { arch: "amd64", cpu: 2000, memory: 4096 },
      aws: { region: "us-east-1", group: "example-workers", secret: "example-scaler" },
    },
    Repository: {
      url: "https://example.com/deploy.git",
      branch: "main",
      path: "manifests",
      interval: "1m",
      mode: "report",
    },
    Config: { data: { greeting: "hello" } },
  },
  editable = (kind) => Object.hasOwn(exampleSpecs, kind);
const date = (s) => (s ? new Date(s).toLocaleString() : "not set"),
  bytes = (n) =>
    n == null
      ? "n/a"
      : n >= 2 ** 30
        ? (n / 2 ** 30).toFixed(1) + " GiB"
        : n >= 2 ** 20
          ? (n / 2 ** 20).toFixed(1) + " MiB"
          : (n / 1024).toFixed(1) + " KiB";
let state = {},
  objects = new Map(),
  usage = new Map(),
  series = {},
  hours = 1,
  historyError = "",
  busy = false,
  historyID = 0,
  logAbort,
  selectedUID,
  paused = false,
  buffer = "",
  selected = "";
const route = () => location.hash.slice(1),
  list = (k) => state[k] || [],
  obj = () => objects.get(route()),
  children = (o) => [...objects.values()].filter((x) => x.owner === ref(o)),
  nodes = () => list("Node"),
  leader = (n) =>
    !!state.raft?.leader && n.status?.address === state.raft.leader;
async function fetchOK(path, options) {
  const r = await fetch(path, options);
  if (r.status === 401)
    throw Error("Session expired. Sign in again through the operator page.");
  if (!r.ok) throw Error((await r.text()).slice(0, 1500) || r.statusText);
  return r;
}
async function api(path, body) {
  return (
    await fetchOK(
      path,
      body
        ? {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(body),
          }
        : {},
    )
  ).json();
}
const pollSeconds = 6, sampleLimit = 120;
function sample(top) {
  const next = new Map();
  for (const { node, usage: u, error } of top || []) {
    if (error || !u) {
      next.set(node, { error });
      continue;
    }
    const old = usage.get(node),
      dt = (Date.parse(u.time) - Date.parse(old?.time)) / 1000;
    const cpu = u.cpuTotal
      ? u.cpuTotal > old?.cpuTotal
        ? (100 * ((u.cpuBusy || 0) - (old.cpuBusy || 0))) /
          (u.cpuTotal - old.cpuTotal)
        : null
      : (u.cpuPercent ?? null);
    const mem =
      u.memTotal && valid(u.memUsed) ? (100 * u.memUsed) / u.memTotal : null;
    const recent = {};
    for (const [k, v] of Object.entries({
      CPU: cpu,
      Memory: mem,
      Load: u.load?.[0],
    })) {
      recent[k] = [
        ...(old?.recent?.[k] || []),
        [Date.parse(u.time) / 1000, v],
      ].slice(-sampleLimit);
    }
    for (const i of u.instances || []) {
      const prev = old?.instances?.find(
        (x) => x.uid === i.uid && x.name === i.name,
      );
      if (prev && dt > 0 && i.cpu >= prev.cpu)
        i.rate = ((i.cpu - prev.cpu) / dt) * 100;
    }
    next.set(node, { ...u, cpu, mem, recent });
  }
  // Retain only the timeline across failed or missing reads, never counters
  // or instance usage. Each missed poll ages one slot out of the window.
  for (const [node, old] of usage) {
    const misses = (old.misses || 0) + 1;
    if (!old.recent || next.get(node)?.recent || misses >= sampleLimit) continue;
    const recent = {};
    for (const [k, points] of Object.entries(old.recent))
      recent[k] = [...points, [points.at(-1)[0] + pollSeconds, null]].slice(-sampleLimit);
    next.set(node, { ...next.get(node), recent, misses });
  }
  usage = next;
}
async function refresh() {
  if (busy) return;
  busy = true;
  try {
    const s = await api("state");
    state = s;
    sample(state.top);
    objects = new Map(kinds.flatMap(list).map((o) => [ref(o), o]));
    sampleServices();
    draw();
    $("#pulse").textContent = "Live  " + new Date().toLocaleTimeString();
    $("#pulse").className = "";
    if (s.history && !historyID) loadHistory();
  } catch (e) {
    $("#pulse").textContent = "Stale";
    $("#errors").textContent = e.message;
  } finally {
    busy = false;
  }
}
async function loadHistory() {
  if (!state.history) return;
  const id = ++historyID;
  try {
    const response = await fetchOK("history?hours=" + hours);
    const data = await response.json();
    if (id !== historyID) return;
    const step = hours * 30, end = Number(response.headers.get("X-Nothing-History-End"));
    if (!Number.isSafeInteger(end) || end <= 0 || end % step) throw Error("Missing history range");
    for (const rows of Object.values(data))
      for (const row of rows || [])
        row.values = slots(row.values, end, step).map((v, i) => [end + (i - 120) * step, v]);
    series = data;
    historyError =
      Object.keys(data).length < 9 ? "Some metric queries failed." : "";
  } catch (e) {
    if (id !== historyID) return;
    historyError = e.message;
    series = {};
  }
  draw();
}
function slots(values, end, step) {
  const result = Array(121).fill(null);
  for (const point of values || []) {
    if (!Array.isArray(point)) continue;
    const [t, raw] = point, i = 120 + (t - end) / step;
    if (Number.isFinite(t) && Number.isInteger(i) && i >= 0 && i <= 120 &&
        typeof raw === "string" && raw.trim() && valid(raw)) result[i] = +raw;
  }
  return result;
}
const traces = (name, key, data = series) =>
  (data[key] || []).filter(
    (s) => {
      const instance = s?.metric?.instance;
      return instance === name || (typeof instance === "string" && instance.startsWith(name + ":") && /^\d+$/.test(instance.slice(name.length + 1)));
    },
  );
const last = (values) => values?.at(-1)?.[1],
  valid = (n) => n != null && Number.isFinite(Number(n));
function value(name, k) {
  const u = usage.get(name);
  if (k === "CPU" && valid(u?.cpu)) return u.cpu;
  if (k === "Memory" && valid(u?.mem)) return u.mem;
  const nums = traces(name, k)
    .map((s) => last(s.values))
    .filter(valid)
    .map(Number);
  return nums.length ? Math.max(...nums) : null;
}
function units(k, n) {
  if (!valid(n)) return "n/a";
  if (["CPU", "Memory", "Disk"].includes(k)) return Math.round(n) + "%";
  if (k === "Temperature") return Math.round(n) + " °C";
  return k === "Load" ? Number(n).toFixed(2) : bytes(+n) + "/s";
}
function plot(values = [], pct = true) {
  const points = values.filter((v) => valid(v[1]));
  if (!points.length) return "<small>No samples</small>";
  const high = Math.max(pct ? 100 : 0.01, ...points.map((v) => Number(v[1]))),
    start = values[0][0],
    width = values.at(-1)[0] - start || 1;
  let path = "", move = true;
  for (const [t, n] of values) {
    if (!valid(n)) {
      move = true;
      continue;
    }
    const x = (((t - start) / width) * 300).toFixed(1), y = (98 - (n / high) * 96).toFixed(1);
    // A round cap on a zero-length segment keeps isolated readings visible.
    path += move ? `M${x},${y}h0` : `L${x},${y}`;
    move = false;
  }
  return `<svg viewBox="0 0 300 100" preserveAspectRatio="none" aria-hidden="true"><path d="${path}" fill="none" stroke="currentColor" stroke-linecap="round" stroke-width="1.7" vector-effect="non-scaling-stroke"/></svg>`;
}
const range = () =>
  state.history
    ? `<div class="row">${[1, 6, 24].map((h) => `<button data-hours="${h}" class="${h === hours ? "primary" : ""}">${h}h</button>`).join("")}</div>`
    : `<small>Last ${sampleLimit} polls</small>`;
function graphs(n) {
  return (
    `<section><div class="between"><h2>Vitals</h2>${range()}</div><div class="grid">` +
    [
      "CPU",
      "Memory",
      "Disk",
      "Load",
      "Temperature",
      "Receive",
      "Send",
      "Read",
      "Write",
    ]
      .map((k) => {
        let a = traces(n, k);
        if (!a.length && usage.get(n)?.recent?.[k])
          a = [{ metric: {}, values: usage.get(n).recent[k], live: true }];
        return a
          .map(
            ({ metric, values, live }) =>
              `<div class="tile graph ${k.toLowerCase()}"><div class="between"><span>${k} ${esc(metric.mountpoint)}</span><strong>${units(k, last(values))}</strong></div>${plot(values, ["CPU", "Memory", "Disk"].includes(k))}<div class="between"><small>${live ? "Recent agent samples" : esc(date(values[0]?.[0] * 1000))}</small><small>Peak ${units(k, Math.max(...values.map((v) => v[1]).filter(valid)))}</small></div></div>`,
          )
          .join("");
      })
      .join("") +
    "</div></section>"
  );
}
function pressureView(name, { end, step, window, series: data }) {
  const start = end - 120 * step,
    when = (t) => esc(date(t * 1000)),
    pct = (n) => n == null ? "n/a" : n.toFixed(2) + "%";
  function graph(key, label) {
    const absent = (reason) => `<p>${label}: ${reason}</p>`;
    if (!Array.isArray(data[key])) return absent("Query failed");
    const rows = traces(name, key, data);
    if (!rows.length) return absent("No series");
    if (rows.length !== 1) return absent("Multiple exporter series for this node");
    // Keep holes in the time axis. In particular the last observed sample
    // isn't necessarily a reading at the end of the selected range.
    const readings = slots(rows[0].values, end, step).map(n => n >= 0 ? n : null);
    const samples = readings.filter(valid);
    if (!samples.length) return absent("No samples");
    const peak = Math.max(...samples),
      bars = readings.map((n, i) => {
        if (n == null) return "";
        const h = Math.max(1, Math.min(100, n));
        return `<rect x="${i * 3}" y="${100 - h}" width="2" height="${h}" fill="currentColor"><title>${when(start + i * step)}: ${pct(n)}</title></rect>`;
      }).join("");
    return `<section class="tile graph"><div class="between"><span>${label}</span><strong>At end ${pct(readings.at(-1))}</strong></div>` +
      `<svg viewBox="0 0 363 100" preserveAspectRatio="none">${bars}</svg>` +
      `<div class="between"><small>Peak ${pct(peak)} at ${when(start + readings.indexOf(peak) * step)}</small><small>${samples.length}/121 samples</small></div></section>`;
  }
  return `<p>${when(start)} to ${when(end)}</p>` +
    `<p>Estimated time with at least one task stalled, over ${window / 60} minutes per sample. Not the agent's 10-second placement reading. Gaps mean no data.</p>` +
    graph("cpu", "CPU") + graph("memory", "Memory") + graph("io", "I/O");
}
function issue(o) {
  const s = o.status || {},
    p = o.spec || {};
  switch (o.kind) {
    case "Node":
      if (!s.ready) return "No heartbeat";
      if (s.rescue === "consumed") return "Supervisor took over. Drain and restart to rearm rescue.";
      if (s.rescue === "deferred") return "Rescue checkpoint deferred or stale. Check the supervisor journal.";
      if (s.rescue === "waiting") return "Waiting for first rescue checkpoint";
      if (p.drain || p.unschedulable) return p.drain ? "Draining" : "Cordoned";
      if (usage.get(o.name)?.error) return usage.get(o.name).error;
      for (const k of ["Disk", "Memory", "CPU"])
        if (value(o.name, k) >= 90)
          return k + " at " + units(k, value(o.name, k));
      break;
    case "Service":
      if (s.message) return s.message;
      if (
        s.ready !== (p.every ? s.replicas : (p.replicas ?? 1)) ||
        s.updated !== s.replicas
      )
        return "Check placement, probes and rollout";
      break;
    case "Instance":
      if (
        p.desired === "run" &&
        (s.phase === "lost" ||
          s.phase === "failed" ||
          s.phase === "pending" ||
          (s.phase === "running" &&
            !s.ready &&
            o.owner?.startsWith("Service/")))
      )
        return s.message || s.phase + " · inspect tasks and logs";
      break;
    case "Run":
    case "Job":
      if (s.phase === "failed") return s.message || "Failed · inspect attempts";
      break;
    case "Route": {
      const missing = [];
      if (!state.errors?.Service && !objects.has("Service/" + p.service)) missing.push("Service not found");
      if (
        p.canaryService &&
        !state.errors?.Service &&
        !objects.has("Service/" + p.canaryService)
      )
        missing.push(`Canary Service not found: ${p.canaryService}`);
      return missing.join("; ");
    }
    default:
      return s.message || "";
  }
  return "";
}
const canaryGate = (phase) => ["gated", "measuring", "verifying", "timed"].includes(phase);
function canaryLabel(o) {
  const p = o.spec, s = o.status || {};
  if (!p.canarySteps) return `${p.canaryPercent}% ${p.canaryService}`;
  const phase = s.generation === o.generation && s.phase ? s.phase : "inactive";
  const weight = canaryGate(phase) || phase === "observing" || phase === "promoted" ? s.weight || 0 : 0;
  const next = canaryGate(phase) && s.awaiting ? `, approve ${s.awaiting}%` : "";
  return `${weight}% ${p.canaryService} (${phase}${next})`;
}
function describe(o) {
  const s = o.status || {},
    p = o.spec || {},
    u = usage
      .get(p.node)
      ?.instances?.find((i) => i.uid === o.uid && i.name === o.name);
  switch (o.kind) {
    case "Node":
      return [
        s.ready ? "Ready" : "Offline",
        [`${s.os} / ${s.arch} · ${s.ip}`, state.upgrades?.[o.name]]
          .filter(Boolean)
          .join(" · "),
      ];
    case "Service":
      return [
        `${s.ready ?? 0}/${p.every ? (s.replicas ?? 0) : (p.replicas ?? 1)} ready`,
        `${s.updated ?? 0} updated · g${o.generation}`,
      ];
    case "Instance":
      return [
        s.phase || "pending",
        `${p.node || "unplaced"} · ${s.restarts || 0} restarts` +
          (u?.procs
            ? ` · ${units("CPU", u.rate)} CPU · ${bytes(u.memory)}`
            : ""),
      ];
    case "Route":
      return [
        p.canaryService
          ? `${p.service} + ${canaryLabel(o)}`
          : p.service,
        p.host + (p.path || "/"),
      ];
    case "Repository":
      return [p.mode, `${p.branch}:${p.path} every ${p.interval}`];
    case "Pool":
      return [`${s.desired ?? 0} desired`, `${p.min ?? 0} to ${p.max} nodes`];
    case "Schedule":
      return [p.suspend ? "Paused" : p.cron, "Next " + date(s.next)];
    case "Config":
    case "Secret":
      return [
        `${Object.keys(p.data || {}).length} keys`,
        o.kind === "Secret" ? "Values hidden" : "g" + o.generation,
      ];
    case "Workflow":
      return [`${Object.keys(p.jobs || {}).length} jobs`, "g" + o.generation];
    default:
      return [s.phase || "pending", date(s.finished || s.started || o.created)];
  }
}
const lamp = (bad) => `<i class="lamp ${bad ? "warn" : "ok"}"></i>`;
function rows(all) {
  if (!all.length) return '<p class="empty">No matches</p>';
  return all
    .map((o) => {
      const [phase, more] = describe(o),
        bad = issue(o);
      return `<a class="item" href="#${esc(ref(o))}"><strong>${lamp(bad)}${esc(o.name)}</strong><small>${esc(o.kind)}${o.owner ? " · " + esc(o.owner) : ""}</small><span>${esc(phase)}</span><small>${esc(more)}</small>${bad ? `<div class="sub warn">${esc(bad)}</div>` : ""}</a>`;
    })
    .join("");
}
function tile(o) {
  const n = o.name,
    u = usage.get(n),
    bad = issue(o);
  return (
    `<a class="tile" href="#Node/${esc(n)}"><div class="between"><strong>${lamp(bad)}${esc(n)}</strong><small>${leader(o) ? "LEADER" : state.raft?.peers?.includes(o.status?.address) ? "VOTER" : "WORKER"}</small></div><p class="sub">${esc(o.status?.ip)} · ${esc(o.status?.os)} · ${u?.cpus ?? "?"} cores</p>` +
    ["CPU", "Memory", "Disk"]
      .map((k) => {
        const line = traces(n, k).sort(
            (a, b) => (last(b.values) ?? -Infinity) - (last(a.values) ?? -Infinity),
          )[0],
          v = value(n, k);
        return `<div class="meter ${k.toLowerCase()}" title="${esc(line?.metric.mountpoint || (!line ? "Recent agent samples" : hours + "h"))}"><span>${k}</span>${plot(line?.values || u?.recent?.[k])}<span>${units(k, v)}</span></div>`;
      })
      .join("") +
    `<div class="sub ${bad ? "warn" : ""}">${esc(bad || `${bytes(u?.memUsed)} / ${bytes(u?.memTotal)} · load ${u?.load?.[0] ?? "n/a"}`)}</div></a>`
  );
}
const fold = (label, v, open = false) =>
  `<details ${open ? "open" : ""}><summary>${esc(label)}</summary><pre>${esc(json(v))}</pre></details>`;
function backupView(report) {
  if (!report) return "";
  const p = report.point,
    d = p?.replacement,
    seconds = (n) => `${Number(n.toPrecision(4))}s`,
    issues = report.findings.map((s) => `<p class="warn">${esc(s)}</p>`).join("");
  return (
    `<section><h2>Backup drill report</h2>${issues}` +
    (p
      ? `<div class="row"><span>Requested ${esc(date(p.started))}</span>` +
        `<span>Age ${seconds(p.ageSeconds)} (limit ${seconds(p.maxAgeSeconds)})</span>` +
        `<span>Raft index ${esc(p.index)}</span><span>${esc(p.kept)} kept</span>` +
        `<span>Isolated drill ${seconds(p.drillSeconds)}` +
        (p.maxDrillSeconds ? ` (limit ${seconds(p.maxDrillSeconds)})` : "") +
        "</span></div>"
      : "") +
    (d
      ? `<div class="row"><span>Replacement drill ${seconds(d.drillSeconds)}</span>` +
        `<span>Raft index ${esc(d.index)}</span><span>Archive age ${seconds(d.ageSeconds)} (limit ${seconds(d.maxAgeSeconds)})</span>` +
        `<span>${esc(d.voters)} voters</span><span>${esc(d.secretsResealed)} Secrets resealed</span>` +
        (d.seedBootSeconds > 0 ? `<span>Seed boot and replication ${seconds(d.seedBootSeconds)}</span>` : "") + "</div>"
      : "") +
    "<small>Last reports only. No archive check here. Only a replacement drill can test Secret decryption. Neither drill tests volumes or workload startup.</small></section>"
  );
}
function overview() {
  const raft = state.raft || {},
    bad = [...objects.values()].filter(issue),
    ready = nodes().filter((n) => n.status?.ready).length,
    svc = list("Service"),
    lead = nodes().find(leader)?.name || raft.leader;
  return `<div class="between"><div><div class="eyebrow">Cluster pulse</div><h1>${ready} of ${nodes().length} nodes ready</h1></div>${range()}</div><div class="row"><a class="pill" href="#Service">${svc.filter((o) => !issue(o)).length}/${svc.length} services settled</a><a class="pill" href="#Instance">${list("Instance").filter((o) => o.status?.phase === "running").length} running</a><span class="pill ${!lead || !raft.caught_up ? "bad" : ""}">Raft · ${esc(lead || "No leader")} · ${raft.caught_up ? "caught up" : "check replication"}</span>${btn("events", "Cluster events")}${state.audit ? btn("audit", "Mutation audit") : ""}${btn("why-pending", "Pending work")}${btn("capacity", "Capacity")}${state.gitset ? btn("git-drift", "Git drift") : ""}${nodes().length ? btn("simulate", "Simulate node loss") : ""}</div>
${backupView(state.backup)}${bad.length ? `<section><h2 class="warn">Investigate · ${bad.length}</h2>${rows(bad.slice(0, 6))}${bad.length > 6 ? '<a href="#Issues">See all issues</a>' : ""}</section>` : ""}<div class="grid">${nodes().map(tile).join("")}</div>${fold("Raft · term " + raft.term + " · applied " + raft.applied + " / " + raft.commit, raft)}<section><h2>Recent activity</h2>${rows([...list("Job"), ...list("Run"), ...svc].sort((a, b) => b.version - a.version).slice(0, 8))}</section>`;
}
const btn = (action, label, cls = "") =>
  `<button class="${cls}" data-action="${action}">${label}</button>`;
// A single apply can create multiple objects with the same store index.
const serviceKey = (o) => o.name + ":" + o.uid,
  health = new Map();
function sampleServices() {
  if (!Array.isArray(state.Service)) return;
  const live = new Set();
  for (const o of list("Service")) {
    live.add(serviceKey(o));
    const replicas = children(o).filter(
      (i) => i.kind === "Instance" && i.status?.phase === "running",
    );
    const samples = replicas.map((i) =>
      usage
        .get(i.spec.node)
        ?.instances?.find((x) => x.uid === i.uid && x.name === i.name),
    );
    function total(key) {
      return samples.length && samples.every((x) => x?.procs && valid(x[key]))
        ? samples.reduce((n, x) => n + x[key], 0)
        : null;
    }
    const values = health.get(serviceKey(o)) || {};
    for (const [k, v] of Object.entries({
      Ready: o.status?.ready,
      CPU: total("rate"),
      RSS: total("memory"),
    }))
      values[k] = [...(values[k] || []), [Date.now() / 1000, v]].slice(-sampleLimit);
    health.set(serviceKey(o), values);
  }
  for (const id of health.keys()) if (!live.has(id)) health.delete(id);
}
function serviceGraphs(o) {
  return (
    '<div class="grid">' +
    Object.entries(health.get(serviceKey(o)) || {})
      .map(([k, v]) => {
        const n = last(v),
          label = !valid(n)
            ? "n/a"
            : k === "RSS"
              ? bytes(n)
              : k === "CPU"
                ? units(k, n)
                : n;
        return `<div class="tile graph ${k === "RSS" ? "memory" : ""}"><div class="between">${k}<strong>${esc(label)}</strong></div>${plot(v, false)}<small>Since ${esc(date(v[0][0] * 1000))} · ${k === "CPU" ? "100% per core" : k === "Ready" ? "replicas" : "resident memory"}</small></div>`;
      })
      .join("") +
    "</div>"
  );
}
function versionLabels(s) {
  return [
    `Control: ${s.version || "unknown"}`,
    `Supervisor: ${s.supervisorVersion || "unknown"}`,
    `Installed: ${s.installedVersion || "unknown"}`,
    `Idle upgrade: ${s.idleUpgrade || "unknown"}`,
    ...(s.rescue ? [`Rescue: ${s.rescue}`] : []),
  ];
}
function detail(o) {
  const k = o.kind,
    n = o.name,
    s = o.status || {},
    p = o.spec || {},
    u = usage.get(n),
    bad = issue(o);
  let related = children(o),
    actions = "",
    extra = "";
  if (k === "Node") {
    related = list("Instance").filter((i) => i.spec.node === n);
    actions =
      btn("node", "Edit scheduling") + btn("inspect", "Preview cleanup");
    if (state.history) actions += btn("pressure", "Pressure history");
    extra =
      `<section class="row">${[
        s.ip,
        s.os,
        s.arch,
        ...versionLabels(s),
        state.upgrades?.[n],
        u?.uptime ? Math.floor(u.uptime / 3600) + "h uptime" : null,
        u?.procs ? u.procs + " processes" : null,
        bytes(u?.memUsed) + " / " + bytes(u?.memTotal),
      ]
        .filter(Boolean)
        .map((x) => `<span class="pill">${esc(x)}</span>`)
        .join("")}</section>` + graphs(n);
  }
  if (k === "Service") {
    related.push(
      ...list("Route").filter(
        (x) => x.spec.service === n || x.spec.canaryService === n,
      ),
    );
    extra = `<section><h2>${esc(describe(o).join(" · "))}</h2>${serviceGraphs(o)}</section>`;
  }
  if (k === "Route") {
    extra = `<a href="#Service/${esc(p.service)}">Open ${esc(p.service)}</a>`;
    if (p.canaryService)
      extra += ` + <a href="#Service/${esc(p.canaryService)}">${esc(canaryLabel(o))}</a>`;
    if (p.canarySteps && s.generation === o.generation && s.reason)
      extra += `: ${esc(s.reason)}`;
    if (s.generation === o.generation && s.phase === "timed" && s.deadline)
      extra += ` (deadline ${esc(s.deadline)})`;
    if (canPromote(o))
      actions += btn("promote", `Promote to ${s.awaiting}%`);
  }
  if (k === "Instance")
    extra = `<section><a href="#Node/${esc(p.node)}">Node · ${esc(p.node)}</a></section>`;
  if (["Service", "Job", "Instance"].includes(k))
    actions += btn("logs", "Live logs", "primary") + btn("explain", "Explain placement");
  if (k === "Service") actions += btn("dependencies", "Dependencies");
  if (k === "Secret") actions += btn("rotation", "Check rotation");
  if (["Node", "Service", "Route", "Secret", "Config"].includes(k))
    actions += `<a class="pill" href="#Topology/${esc(ref(o))}">Topology</a>`;
  actions += btn("events", "Events");
  if (state.audit) actions += btn("audit", "Mutation audit");
  if (["Schedule", "Workflow"].includes(k)) actions += btn("start", "Run now");
  if (
    ["Job", "Run"].includes(k) &&
    !["failed", "succeeded", "cancelled"].includes(s.phase)
  )
    actions += btn("cancel", "Cancel");
  if (k === "Run")
    actions +=
      btn("approve", "Approve job") +
      btn("retry", "Retry failed") +
      btn("rerun", "Rerun");
  const compare = gitManaged(o) && state.gitset === o.labels.gitset;
  const propose = compare && state.gitPR;
  if (editable(k) && !o.owner) {
    if (!propose) actions += btn("edit", "Edit");
    actions += btn("history", deployment(o) ? "Deployment timeline" : "Revisions");
    if (!propose) actions += btn("delete", "Delete", "bad");
  }
  if (k === "Repository") {
    related = [...objects.values()].filter((x) => gitManaged(x) && x.labels.gitset === n);
    const approval = p.approvedCommit ? `<p>Approved commit <code>${esc(p.approvedCommit)}</code></p>` : "";
    extra = `<section><h2>${esc(p.mode)} · ${esc(p.interval)}</h2><code>${esc(p.url)}</code><p>${esc(p.branch)}: ${esc(p.path)}</p>${approval}<p>Policy only. Run nothing sync separately. Review a new version before restarting sync.</p></section>`;
  }
  if (gitManaged(o)) {
    if (objects.has(`Repository/${o.labels.gitset}`))
      actions += `<a class="pill" href="#Repository/${esc(o.labels.gitset)}">Repository policy</a>`;
    if (compare) actions += btn("git-drift", propose ? "Git drift &amp; propose PR" : "Git drift");
    const source = o.gitCommit ? `Commit <code>${esc(o.gitCommit)}</code>` : "No recorded commit";
    const hold = o.gitHold ? `<p class="warn">Rollback paused sync for this Git set. Review before resuming.</p>` : "";
    extra = `<section><h2>Git set ${esc(o.labels.gitset)}</h2>${source}${hold}</section>` + extra;
  }
  return `<div class="eyebrow"><a href="#${k}">${plural(k)}</a> / g${o.generation || 0}</div><h1>${esc(n)}</h1>${o.owner ? `<a class="pill" href="#${esc(o.owner)}">${esc(o.owner)}</a>` : ""}<section class="row">${actions}</section>${bad ? `<section class="warn">${esc(bad)}</section>` : ""}${extra}${related.length ? `<section><h2>Related · ${related.length}</h2>${rows(related)}</section>` : ""}${fold("Status", s, true)}${fold("Spec", p)}${fold("Metadata", { ...o, spec: undefined, status: undefined })}`;
}
function maintenanceJob(j) {
  const m = j.spec.maintenance, s = j.status || {}, p = s.maintenance || {};
  if (s.generation && s.generation !== j.generation)
    return `<div class="item"><strong>${reportLink(ref(j))}</strong><span class="warn">Job changed, review status</span></div>`;
  const step = [];
  if (p.target) step.push("Target " + reportLink("Node/" + p.target));
  if (p.stage) step.push(esc(p.stage));
  if (p.reboot) step.push("reboot required");
  if (p.instance) {
    // A check can run on the primary instead of the target. Don't attribute
    // an unrelated assignment to this step when the lists disagree.
    const key = "Instance/" + p.instance, i = objects.get(key);
    if (i?.owner === ref(j) && validID(j.generation) && i.spec?.generation === j.generation && i.spec.node)
      step.push(reportLink(key) + " on " + reportLink("Node/" + i.spec.node));
    else step.push(esc(key) + " (assignment unavailable)");
  }
  return `<div class="item"><strong>${reportLink(ref(j))}</strong>` +
    (m.dryRun ? `<span class="pill">Dry run</span>` : "") +
    `<span class="${s.phase === "failed" ? "bad" : ""}">${esc(s.phase || "pending")}</span>` +
    `<span>${p.completed?.length || 0}/${m.nodes?.length ?? "?"} complete</span>` +
    (p.until ? `<small>Window ends ${esc(date(p.until))}</small>` : "") +
    (step.length ? `<div class="sub">${step.join(" · ")}</div>` : "") +
    (s.message && (!p.instance || s.phase === "failed") ? `<div class="sub warn">${esc(s.message)}</div>` : "") +
    `</div>`;
}
function maintenance() {
  const jobs = list("Job").filter((j) => j.spec?.maintenance).sort((a, b) => b.version - a.version);
  const failures = jobs.filter((j) => j.status?.phase === "failed").length;
  const active = [], finished = [];
  for (const j of jobs) {
    const done = ["succeeded", "cancelled", "failed"].includes(j.status?.phase);
    (done ? finished : active).push(maintenanceJob(j));
  }
  const fleet = nodes().slice().sort((a, b) => a.name.localeCompare(b.name)).map((n) => {
    const s = n.status || {}, status = state.upgrades?.[n.name] || "Upgrade status unavailable";
    const flags = [leader(n) && "Leader", n.spec?.drain ? "Draining" : n.spec?.unschedulable && "Cordoned"];
    if (s.recoveryOnly) flags.push("Recovery only");
    return `<a class="item" href="#${esc(ref(n))}"><strong>${esc(n.name)}</strong>` +
      flags.filter(Boolean).map((f) => `<span class="pill">${f}</span>`).join("") +
      `<span>${esc(status)}</span><div class="sub">${versionLabels(s).map(esc).join(" · ")}</div></a>`;
  });
  return `<h1>Maintenance</h1><div class="row">${btn("capacity", "Capacity")}${btn("events", "Cluster events")}</div>` +
    `<section><h2>Rolling maintenance</h2><small>Last reported steps. Even a failed or cancelled Job can hold nodes. Check Capacity for reservations.</small>` +
    (state.errors?.Job ? `<p class="warn">Maintenance jobs unavailable</p>` :
      (active.join("") || `<p class="empty">No active maintenance jobs listed</p>`) +
      (finished.length ? `<details><summary>Finished maintenance jobs · ${finished.length}${failures ? ` <span class="bad">(${failures} failed)</span>` : ""}</summary>${finished.join("")}</details>` : "")) +
    `</section><section><h2>Supervisor upgrades</h2><small>Reported versions, not a check that it's safe to restart.</small>` +
    (state.errors?.Node ? `<p class="warn">Nodes unavailable</p>` : fleet.join("") || `<p class="empty">No nodes listed</p>`) + `</section>`;
}
function topology(focus = "") {
  // Group the edges once per draw. Keep dangling references visible
  // when the separate lists disagree during a rollout or a partial refresh.
  const groups = new Map();
  function service(key) {
    if (!groups.has(key))
      groups.set(key, { routes: [], inputs: state.serviceInputs?.[key], replicas: [] });
    return groups.get(key);
  }
  for (const s of list("Service")) service(ref(s));
  for (const r of list("Route")) {
    const { service: main, canaryService } = r.spec;
    service("Service/" + main).routes.push([ref(r), "primary"]);
    if (canaryService)
      service("Service/" + canaryService).routes.push([ref(r), "canary"]);
  }
  for (const i of list("Instance")) {
    if (!i.owner?.startsWith("Service/")) continue;
    if (["failed", "stopped", "lost", "succeeded"].includes(i.status?.phase)) continue;
    service(i.owner).replicas.push(i);
  }
  function vertex(key, note = "") {
    if (key.startsWith("Volume/")) return `<span>${esc(key)}</span>`;
    const o = objects.get(key);
    if (!o) {
      const missing = state.errors?.[key.split("/")[0]] ? "unavailable" : "not listed";
      note = [note, missing].filter(Boolean).join(" · ");
    }
    const current = key === focus ? ' aria-current="true"' : "";
    return `<a href="#Topology/${esc(key)}"${current}>${esc(key)}</a>` +
      (note ? ` <small class="${o ? "" : "warn"}">${esc(note)}</small>` : "");
  }
  function replica(i) {
    const p = i.spec, s = i.status || {}, node = p.node && "Node/" + p.node;
    const target = objects.get(node);
    const phase = p.desired === "stop" ? "stopping" :
      s.phase === "running" ? (s.ready ? "ready" : "not ready") : s.phase || "pending";
    return `<div class="assignment"><div>${reportLink(ref(i))} <small>g${esc(p.generation)} · ${esc(phase)}</small></div>` +
      `<div>${node ? vertex(node, target?.status?.ready ? "online" : target ? "offline" : "") : "unplaced"}</div></div>`;
  }
  const paths = [];
  for (const key of [...groups.keys()].sort()) {
    const { routes, inputs, replicas } = groups.get(key);
    if (
      focus && focus !== key &&
      !routes.some(([r]) => r === focus) && !inputs?.includes(focus) &&
      !replicas.some((i) => i.spec.node && "Node/" + i.spec.node === focus)
    ) continue;
    const svc = objects.get(key);
    const from = routes.map(([r, role]) => vertex(r, role));
    if (state.errors?.Route) from.push("Routes unavailable");
    if (inputs) {
      for (const v of inputs) from.push(vertex(v));
    } else from.push("Inputs unavailable");
    paths.push(`<section class="tile path"><div><div class="eyebrow">Routes and inputs</div>` +
      (from.map((v) => `<div>${v}</div>`).join("") || "None listed") +
      `</div><div><h2>${vertex(key)}</h2>${svc ? `<small>${esc(describe(svc).join(" · "))}</small>` : ""}</div>` +
      `<div><div class="eyebrow">Instances and nodes</div>` + (state.errors?.Instance ? "Instances unavailable" :
        replicas.map(replica).join("") || "No active instances listed") + `</div></section>`);
  }
  return `<div class="eyebrow">Inventory / ${paths.length} service path${paths.length === 1 ? "" : "s"}</div><h1>Topology</h1>` +
    `<p>Select a link to focus on related Services. Instance links open details. Lists refresh separately; these are not live traffic paths.</p>` +
    (focus ? `<section class="row"><a class="pill" href="#Topology">All paths</a> ${esc(focus)}` +
      (objects.has(focus) ? `<a class="pill" href="#${esc(focus)}">Open details</a>` : "") + `</section>` : "") +
    (paths.join("") || "<section>No matching paths in this refresh.</section>");
}
function draw() {
  const q = $("#find").value.trim().toLowerCase(),
    r = route(),
    kind = r.split("/")[0];
  $("#errors").textContent = [
    ...Object.entries(state.errors || {}).map(([k, v]) => k + ": " + v),
    historyError,
  ]
    .filter(Boolean)
    .join("\n");
  $("nav").innerHTML = ["", "Topology", "Maintenance", ...kinds]
    .map((k) => {
      const inventory = kinds.includes(k);
      return `<a href="#${k}" class="${kind === k ? "current" : ""}">${inventory ? plural(k) : k || "Overview"} <b>${inventory ? list(k).length : ""}</b></a>`;
    })
    .join("");
  const opened = [...document.querySelectorAll("#view details[open]")].map(
      (x) => x.firstChild.textContent,
    ),
    same = $("#view").dataset.route === r;
  let html;
  if (q)
    html =
      "<h1>Search</h1>" +
      rows(
        [...objects.values()].filter((o) =>
          [ref(o), o.owner, JSON.stringify(o.labels), ...describe(o), issue(o)]
            .join(" ")
            .toLowerCase()
            .includes(q),
        ),
      );
  else if (!r) html = overview();
  else if (kind === "Topology") html = topology(r.slice("Topology/".length));
  else if (r === "Maintenance") html = maintenance();
  else if (r === "Issues")
    html = "<h1>Investigate</h1>" + rows([...objects.values()].filter(issue));
  else if (obj()) html = detail(obj());
  else if (kinds.includes(r))
    html =
      `<div class="eyebrow">Inventory / ${list(r).length}</div><h1>${plural(r)}</h1>` +
      (r === "Node"
        ? btn("capacity", "Capacity") + (nodes().length ? btn("simulate", "Simulate node loss") : "")
        : "") +
      rows(
        list(r)
          .slice()
          .sort(
            (a, b) =>
              Number(!!issue(b)) - Number(!!issue(a)) ||
              (["Run", "Job"].includes(r)
                ? b.version - a.version
                : a.name.localeCompare(b.name)),
          ),
      );
  else html = '<p>Object not found. <a href="#">Back to overview</a></p>';
  $("#view").innerHTML = html;
  $("#view").dataset.route = r;
  if (same)
    document
      .querySelectorAll("#view details")
      .forEach((x) => (x.open = opened.includes(x.firstChild.textContent)));
  if (logAbort) syncLogs();
}
// Stay attached across health refreshes, but never reuse a previous lifetime's buffer.
function closeLogs() {
  logAbort?.abort();
  logAbort = null;
  selected = "";
  selectedUID = undefined;
  $("#incident").disabled = true;
  $("#terminal").hidden = true;
  $("#lines").textContent = buffer = "";
}
function display() {
  if (paused) return;
  const filter = $("#filter").value.toLowerCase(),
    el = $("#lines");
  el.textContent = filter
    ? buffer
        .split("\n")
        .filter((x) => x.toLowerCase().includes(filter))
        .join("\n")
    : buffer;
  el.scrollTop = el.scrollHeight;
}
async function stream(name) {
  logAbort?.abort();
  logAbort = new AbortController();
  const signal = logAbort.signal;
  selected = name;
  selectedUID = objects.get("Instance/" + name)?.uid;
  $("#incident").disabled = !validID(selectedUID);
  buffer = "";
  paused = false;
  $("#pause").textContent = "Pause";
  display();
  $("#stream").textContent = name ? "Connecting · " + name : "No instances";
  if (!name) return;
  try {
    const r = await fetchOK(
      "logs/" +
        encodeURIComponent(name) +
        "?run=" +
        encodeURIComponent($("#task").value),
      { signal },
    );
    if (signal.aborted) return;
    $("#stream").textContent = "Following · " + name;
    const reader = r.body.pipeThrough(new TextDecoderStream()).getReader();
    while (!signal.aborted) {
      const { value, done } = await reader.read();
      if (done || signal.aborted) break;
      buffer = (buffer + value).slice(-256000);
      display();
    }
  } catch (e) {
    if (signal.aborted) return;
    $("#stream").textContent = e.message;
    if (e.message.startsWith("Session expired")) return;
    setTimeout(() => {
      if (!signal.aborted) stream(name);
    }, 10000);
    return;
  }
  if (!signal.aborted) {
    $("#stream").textContent = "Reconnecting · last 100 lines";
    setTimeout(() => {
      if (!signal.aborted) stream(name);
    }, 2000);
  }
}
function syncLogs() {
  const o = obj();
  if (!o) return closeLogs();
  const ins =
    o.kind === "Instance"
      ? [o]
      : children(o)
          .filter((i) => i.kind === "Instance")
          .sort((a, b) => b.uid - a.uid);
  const source = $("#source");
  source.innerHTML = ins
    .map(
      (i) =>
        `<option value="${esc(i.name)}">${esc(i.name + " · " + i.spec.node)}</option>`,
    )
    .join("");
  if (ins.some((i) => i.name === selected)) source.value = selected;
  if (!logAbort || source.value !== selected || objects.get("Instance/" + selected)?.uid !== selectedUID)
    switchLogs();
}
function switchLogs() {
  const name = $("#source").value,
    i = objects.get("Instance/" + name);
  $("#task").innerHTML = [
    "main",
    ...(i?.spec?.template?.sidecars || []).map((s) => s.name),
  ]
    .map((t) => `<option>${esc(t)}</option>`)
    .join("");
  stream(name);
}
$("#source").onchange = switchLogs;
$("#task").onchange = () => stream(selected);
$("#closeLogs").onclick = () => {
  closeLogs();
  $("[data-action=logs]")?.scrollIntoView({ block: "center" });
};
$("#filter").oninput = display;
$("#pause").onclick = (e) => {
  paused = !paused;
  e.target.textContent = paused ? "Resume" : "Pause";
  display();
};
// Application timestamps are hints. Never invent one from the time we
// received a tail, which can include lines from long before this session.
function logTime(line) {
  const m = /^(\d{4}-\d\d-\d\d)(T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d)(?:\.(\d{1,9}))?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)(?=\s|$)/.exec(line);
  if (!m) return NaN;
  const day = Date.parse(m[1]);
  if (!Number.isFinite(day) || new Date(day).toISOString().slice(0, 10) !== m[1]) return NaN;
  const ms = (m[3] || "").padEnd(3, "0").slice(0, 3);
  return Date.parse(`${m[1]}${m[2]}.${ms}${m[4]}`);
}
function eventText(e) {
  return e.type + (e.approver ? " by " + e.approver : "") +
    (e.decision ? " · " + e.decision : "") + (e.node ? " · Node/" + e.node : "");
}
function incidentRefs(i) {
  const refs = new Map([[ref(i), String(i.uid)]]);
  // An owner can be created in the same batch, but not after its child.
  for (let child = i; child.owner && !refs.has(child.owner);) {
    const parent = objects.get(child.owner);
    if (!validID(parent?.uid) || parent.uid > child.uid) {
      refs.set(child.owner, null);
      break;
    }
    refs.set(child.owner, String(parent.uid));
    child = parent;
  }
  const node = "Node/" + i.spec.node, uid = objects.get(node)?.uid;
  refs.set(node, validID(uid) && uid <= i.uid ? String(uid) : null);
  return refs;
}
function incidentView({ lines, recent, refs }, events, audit) {
  const rows = [], other = [], samples = new Map();
  for (const text of lines) {
    const at = logTime(text);
    if (Number.isFinite(at)) rows.push({ at, source: "Log", text });
    else other.push(text);
  }
  for (const e of events || []) {
    if (!e.uid || refs.get(e.object) !== e.uid) continue;
    const at = Date.parse(e.time);
    if (Number.isFinite(at)) rows.push({ at, source: "Event",
      text: `${e.object} · ${eventText(e)} · g${e.generation} · index ${e.index}` });
  }
  const sources = ["Log", "Event", "Node"];
  let notice = "";
  if (audit === null) notice = '<p class="warn">Audit unavailable</p>';
  if (audit) {
    sources.push("Audit");
    const writes = audit.records.filter(e => e.uid && refs.get(e.object) === e.uid && e.action !== "status");
    notice = `<p>Audit at index ${esc(audit.index)}: last ${Math.min(200, writes.length)} of ${writes.length} matching writes, excluding status. Admin is a shared credential.</p>`;
    if (audit.unavailableThrough !== "0")
      notice += `<p class="warn">Audit may be incomplete through index ${esc(audit.unavailableThrough)}.</p>`;
    for (const e of writes.slice(-200)) {
      const at = Date.parse(e.time);
      if (Number.isFinite(at)) rows.push({ at, source: "Audit",
        text: `${e.object} · ${e.action} by ${e.actor} · g${e.generation || "unknown"} · index ${e.index}` });
    }
  }
  for (const k of ["CPU", "Memory", "Load"]) {
    for (const [t, v] of recent?.[k] || []) {
      if (!Number.isFinite(t) || !valid(v)) continue;
      if (!samples.has(t)) samples.set(t, new Map());
      samples.get(t).set(k, `${k} ${units(k, v)}`);
    }
  }
  for (const [t, values] of samples)
    rows.push({ at: Math.round(t * 1000), source: "Node", text: [...values.values()].join(" · ") });
  rows.sort((a, b) => b.at - a.at);
  const counts = sources.map(source => {
    const n = source === "Log" ? lines.length : rows.filter(r => r.source === source).length;
    return `<label><input type="checkbox" data-source="${source}" checked> ${source} (${n})</label>`;
  });
  return `<p>${[...refs].map(([key, uid]) => `${esc(key)} · UID ${uid || "unknown"}`).join(" / ")}</p>` +
    "<p>Snapshot, newest first (UTC). Logs and node samples are by name, not UID. Clocks may differ.</p>" +
    (events ? "" : '<p class="warn">Events unavailable</p>') + notice +
    (other.length ? `<details data-entry="Log"><summary>Logs without a recognized time (${other.length})</summary><pre>${esc(other.join("\n"))}</pre></details>` : "") +
    `<section class="row">${counts.join("")}</section>` +
    rows.map(({ at, source, text }) => `<div class="item" data-entry="${source}">` +
      `<small>${new Date(at).toISOString()}</small> <strong>${source}</strong>` +
      `<div class="sub"><bdi>${esc(text)}</bdi></div></div>`).join("");
}
async function incident() {
  const i = objects.get("Instance/" + selected);
  if (!validID(selectedUID) || i?.uid !== selectedUID) return;
  // Freeze the displayed (possibly paused and filtered) lines and identities
  // before both reads. The live stream can switch replicas meanwhile.
  const snapshot = { refs: incidentRefs(i), recent: usage.get(i.spec.node)?.recent,
    lines: $("#lines").textContent.split("\n").filter(Boolean).slice(-200) };
  modal(`Incident timeline · ${selected} · ${$("#task").value}`, "Reading history...");
  const id = revision;
  const [reply, audit] = await Promise.all([
    api("events").catch(() => null),
    state.audit ? api("audit").catch(() => null) : undefined,
  ]);
  if (id !== revision || !dialog.open) return;
  const fields = $("#fields");
  fields.innerHTML = incidentView(snapshot, Array.isArray(reply) ? reply : null, audit);
  for (const toggle of fields.querySelectorAll("input[data-source]")) {
    toggle.onchange = () => {
      for (const row of fields.querySelectorAll("[data-entry]"))
        if (row.dataset.entry === toggle.dataset.source) row.hidden = !toggle.checked;
    };
  }
}
$("#incident").onclick = incident;
const dialog = $("dialog");
let revision = 0;
function modal(title, fields) {
  ++revision;
  $("#title").textContent = title;
  $("#fields").innerHTML = fields;
  $("#buttons").replaceChildren();
  $("#result").textContent = "";
  if (!dialog.open) dialog.showModal();
}
dialog.onclose = () => {
  if (dialog.open) return;
  ++revision;
  $("#fields").replaceChildren();
};
function button(title, fn) {
  const id = revision,
    b = document.createElement("button");
  b.textContent = title;
  b.className = "primary";
  b.onclick = async () => {
    if (b.disabled) return;
    b.disabled = true;
    try {
      await fn(id);
    } catch (e) {
      if (id === revision) $("#result").textContent = e.message;
    } finally {
      b.disabled = false;
    }
  };
  $("#buttons").append(b);
  return b;
}
function ready(title, request) {
  button(title, async (id) => {
    const result = await api("change", request());
    if (id === revision) {
      modal("Result", `<pre>${esc(json(result))}</pre>`);
      if (result?.run)
        $("#fields").insertAdjacentHTML(
          "beforeend",
          `<a href="#Run/${esc(result.run)}">Open run</a>`,
        );
    }
    refresh();
  });
}
function exampleObject(path) {
  const section = path.split("/")[0],
    kind = editable(section) ? section : "Service";
  return { kind, name: "example", spec: exampleSpecs[kind] };
}
function editor(o) {
  const original = o
    ? { kind: o.kind, name: o.name, labels: o.labels, spec: o.spec }
    : exampleObject(route());
  modal(
    o ? "Edit " + ref(o) : "Create an object",
    '<p>One YAML or JSON document. Preview before applying. Use Secret references for credentials.</p><textarea aria-label="Object" spellcheck="false"></textarea>',
  );
  const area = $("textarea");
  area.value = json(original);
  let confirm;
  area.oninput = () => {
    confirm?.remove();
    $("#result").textContent = "";
  };
  button("Preview", async (id) => {
    confirm?.remove();
    const document = area.value,
      req = {
        action: "preview",
        document,
        kind: o?.kind,
        name: o?.name,
        generation: o?.generation || 0,
      };
    const result = await api("change", req);
    if (id !== revision || area.value !== document) return;
    $("#result").textContent = json(result);
    if (result[0]?.action !== "unchanged")
      confirm = button("Apply " + result[0].ref, async (id) => {
        const response = await api("change", { ...req, action: "apply" });
        if (id === revision) {
          dialog.close();
          location.hash = response[0].ref;
        }
        refresh();
      });
  });
}
function spareCheck(available, minimum, resource = "") {
  if (!minimum) return "";
  const title = `Minimum spare${resource ? " " + resource : ""} ${esc(minimum)}%`;
  if (available == null) return `<p class="warn">${title}: cannot verify.</p>`;
  const met = available >= minimum;
  const result = !met ? "below minimum" : resource ? "met" : "met for both CPU and memory";
  return `<p class="${met ? "ok" : "bad"}">${title}: ${result}.</p>`;
}
function lossSummary({ voters, readyVoters, quorum, services, unplaced, spare, domainNodes, unlabeled }, minimum = 0, disk = 0, iops = 0) {
  const majority = readyVoters >= quorum;
  return (
    (domainNodes ? `<p class="sub">Nodes in this domain: ${esc(domainNodes.join(", "))}</p>` : "") +
    (unlabeled ? `<p class="sub warn">Missing or empty label, not counted as lost: ${esc(unlabeled.join(", "))}</p>` : "") +
    `<h2 class="${majority ? "ok" : "bad"}">Quorum ${majority ? "retained" : "lost"} · ${readyVoters}/${voters} voters ready · ${quorum} required</h2>` +
    (majority
      ? ""
      : '<p class="bad">Without quorum, even replacements that fit cannot be scheduled.</p>') +
    `<p>Affected services: ${services.length} · Unplaced replicas: ${unplaced}</p>` +
    (spare
      ? `<p>Unreserved after replacements: ${esc(spare.cpu)}% CPU · ${esc(spare.memory)}% memory` +
        (spare.disk == null ? "" : ` · ${esc(spare.disk)}% disk`) +
        (spare.iops == null ? "" : ` · ${esc(spare.iops)}% IOPS`) +
        " across schedulable nodes.</p>"
      : majority && !unplaced
        ? '<p class="warn">Spare capacity unknown. Check Raft status and CPU and memory totals on schedulable nodes.</p>'
        : "") +
    spareCheck(spare && Math.min(spare.cpu, spare.memory), minimum) +
    spareCheck(spare?.disk, disk, "disk") +
    spareCheck(spare?.iops, iops, "IOPS") +
    services
      .map((s) => {
        const below = s.ready < Math.max(1, s.minAvailable || 0);
        return `<a class="item" href="#Service/${esc(s.name)}">
        <strong>${esc(s.name)}${s.every ? " (every node)" : ""}</strong>
        <span>${s.lost} lost</span>
        <span class="${below ? "bad" : ""}">${s.ready} still ready${s.minAvailable ? ` (minimum ${s.minAvailable})` : ""}</span>
        <span class="${s.unplaced ? "bad" : ""}">${s.unplaced} unplaced</span>
        ${s.volumes ? `<div class="sub warn">Lost mounts: ${esc(s.volumes.join(", "))}</div>` : ""}
        ${s.placed ? `<div class="sub">Replacements fit on: ${esc(s.placed.join(", "))}</div>` : ""}
        ${s.reason ? `<div class="sub warn">${esc(s.reason)}</div>` : ""}</a>`;
      })
      .join("")
  );
}
function lossDomains(inventory) {
  const domains = new Set();
  for (const n of inventory) {
    const labels = { os: n.status?.os, arch: n.status?.arch, ...n.labels };
    for (const [key, value] of Object.entries(labels)) {
      if (key && value && !key.includes("=")) domains.add(`${key}=${value}`);
    }
  }
  return [...domains].sort();
}
function worstDomainSummary({ domains, unlabeled, services, risks }) {
  const raft = risks?.find((r) => r.object === "Raft");
  const affected = (risks || []).filter((r) => r.object !== "Raft");
  return (
    `<h2 class="${raft ? "bad" : "ok"}">${raft ? `Quorum at risk: ${esc(raft.remaining)} ready, need ${esc(raft.required)}` : "Quorum retained for every single loss"}</h2>` +
    `<p>${esc(domains)} domains checked. ${affected.length} of ${esc(services)} Services below their floor in the worst case.</p>` +
    (unlabeled ? `<p class="warn">Ready nodes excluded for a missing label: ${esc(unlabeled)}</p>` : "") +
    `<p class="sub">Each row assumes its own worst loss. No replacements. Nodes exposed to maintenance aren't counted as survivors.</p>` +
    affected.map((r) => `<div class="item">${reportLink(r.object)} <span class="bad">${esc(r.remaining)} ready, need ${esc(r.required)}</span></div>`).join("")
  );
}
function simulator() {
  const inventory = nodes();
  const values = lossDomains(inventory);
  const keys = [...new Set(["name", ...values.map((v) => v.split("=", 1)[0])])];
  const worst = keys.map((k) => `<option value="${esc(k)}">Any one ${esc(k === "name" ? "node (name)" : k)}</option>`);
  const domains = values.map(
    (d) => `<option value="${esc(d)}">${esc(d)}</option>`,
  );
  const choices = inventory.map((n) => {
    const voter = state.raft?.peers?.includes(n.status?.address);
    return `<label class="pill"><input type="checkbox" value="${esc(n.name)}"> ${esc(n.name)}${voter ? " · voter" : ""}${n.status?.ready ? "" : " · offline"}</label>`;
  });
  modal(
    "Simulate node loss",
    `<p>Lose the selected nodes together or choose a failure domain by label. This estimate does not change the cluster.</p>
     <div class="row">
       <label>Failure domain <select id="loss-domain"><option value="">Individual nodes</option>
         <optgroup label="Worst immediate loss">${worst.join("")}</optgroup>
         <optgroup label="Simulate replacements">${domains.join("")}</optgroup>
       </select></label>
     </div>
     <fieldset><legend>Minimum spare (%)</legend><div class="row">
       <label>CPU and memory <input id="minimum-spare" type="number" min="1" max="100" step="1" placeholder="Off"></label>
       <label>Disk <input id="minimum-disk" type="number" min="1" max="100" step="1" placeholder="Off"></label>
       <label>IOPS <input id="minimum-iops" type="number" min="1" max="100" step="1" placeholder="Off"></label>
     </div></fieldset>
     <fieldset id="scenario"><legend>Nodes</legend><div class="row">${choices.join("")}</div></fieldset>
     <section id="impact" role="status"></section>`,
  );
  const scenario = $("#scenario"),
    domain = $("#loss-domain"),
    minimums = [$("#minimum-spare"), $("#minimum-disk"), $("#minimum-iops")],
    impact = $("#impact"),
    worstCase = () => !!domain.value && !domain.value.includes("="),
    run = button("Simulate", async (id) => {
      const immediate = worstCase();
      if (!immediate && !minimums.every((input) => input.reportValidity())) return;
      const request = immediate
        ? { worstDomain: domain.value }
        : domain.value
          ? { domain: domain.value }
          : { nodes: [...scenario.querySelectorAll(":checked")].map((x) => x.value) };
      scenario.disabled = domain.disabled = true;
      for (const input of minimums) input.disabled = true;
      impact.replaceChildren();
      $("#result").textContent = immediate ? "Checking availability..." : "Checking placement...";
      try {
        const report = await api("simulate", request);
        if (id !== revision) return;
        impact.innerHTML = immediate
          ? worstDomainSummary(report)
          : lossSummary(report, ...minimums.map((input) => Number(input.value)));
        $("#result").textContent = "";
      } finally {
        scenario.disabled = domain.disabled = false;
        for (const input of minimums) input.disabled = immediate;
      }
    });
  impact.before(run);
  domain.onchange = scenario.onchange = () => {
    scenario.hidden = !!domain.value;
    for (const input of minimums) input.disabled = worstCase();
    run.disabled = !domain.value && !scenario.querySelector(":checked");
    impact.replaceChildren();
    $("#result").textContent = "";
  };
  for (const input of minimums) input.oninput = domain.onchange;
  domain.onchange();
}
function reportLink(key) {
  return objects.has(key) ? `<a href="#${esc(key)}">${esc(key)}</a>` : esc(key);
}
function placementView(r) {
  const note = r.nodes?.length
    ? "<small>Current claims, not a past decision. Each rejection shows the first blocker.</small>"
    : "";
  return (
    `<p>${esc(r.detail)}</p>` +
    (r.roles || []).map((c) =>
      `<div class="row item"><strong>Role ${esc(c.role)}</strong><span>${esc(c.ready)} ready</span>` +
      `<span class="${c.unconfirmed ? "warn" : ""}">${esc(c.unconfirmed)} unconfirmed</span></div>`
    ).join("") +
    note +
    (r.nodes || [])
      .map((f) => {
        const fit = f.assigned
          ? "Already assigned"
          : f.rank
            ? `Fits, rank ${f.rank}`
            : "Fits";
        return (
          `<div class="row item"><strong>${reportLink("Node/" + f.node)}</strong>` +
          `<span class="${f.rejected ? "warn" : "ok"}">${esc(f.rejected || fit)}</span>` +
          (f.hint ? `<small class="sub">${esc(f.hint)}</small>` : "") +
          "</div>"
        );
      })
      .join("")
  );
}
function capacityView(rows) {
  return (
    `<p>Held / total, not live usage. Unknown totals show as ?. Ports count free dynamic slots.</p>` +
    (rows
      .map(
        (r) =>
          `<div class="row item"><strong>${reportLink("Node/" + r.node)}</strong>` +
          `<small>${esc(r.state)}${r.reservedForMaintenance ? " · reserved for maintenance" : ""}${r.pressure?.length ? " · " + esc(r.pressure.join(", ")) : ""}</small>` +
          `<span>${esc(r.reservedCPU)}/${esc(r.cpu || "?")} mCPU</span>` +
          `<span>${esc(r.reservedMemory)}/${esc(r.memory || "?")} MiB</span>` +
          (r.disk || r.reservedDisk ? `<span>${esc(r.reservedDisk)}/${esc(r.disk)} MiB disk</span>` : "") +
          (r.iops || r.reservedIOPS ? `<span>${esc(r.reservedIOPS)}/${esc(r.iops)} IOPS</span>` : "") +
          `<span>${esc(r.state === "missing" ? "?" : r.freeDynamicPorts)} ports</span></div>`,
      )
      .join("") || "No nodes or claims.")
  );
}
function dependenciesView(r) {
  const group = (label, refs) =>
    `<section><h3>${label}</h3>${refs.map(reportLink).join(", ") || "None"}</section>`;
  return (
    group("Referenced inputs", r.inputs) +
    group("Primary for", r.primaryFor) +
    group("Canary for", r.canaryFor)
  );
}
function githubLink(repo, path, label) {
  return `<a class="pill" target="_blank" rel="noopener noreferrer" href="https://github.com/${esc(repo)}/${esc(path)}">${esc(label)}</a>`;
}
function proposalView({ github, commit, canSubmit }) {
  if (!github) return "";
  const { repo, dir, base } = github;
  return `<section><h2>Propose a change in ${esc(repo)}</h2>` +
    githubLink(repo, `tree/${commit}/${dir}`, "View manifests at HEAD on GitHub") +
    `<p>Push your change to a branch in this repository. Compare against ${esc(base)}${canSubmit ? " or preview a draft here" : " and confirm the PR on GitHub"}. Branch tips may differ from this checkout.</p>` +
    '<label>Pushed branch <input id="topic" autocomplete="off" spellcheck="false" maxlength="256"></label>' +
    '<div id="compare" role="status"></div></section>';
}
function proposalLink({ repo, base }, topic, commit) {
  if (!topic) return "";
  if (topic === base || topic === "HEAD" || topic.startsWith("refs/") || topic.length > 256 ||
      topic.includes("..") || topic.endsWith(".") || topic.split("/").some(part =>
        !/^[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(part) || part.endsWith(".lock")))
    return "Enter a different branch using letters, digits, underscore, slash, dot or dash.";
  const link = githubLink(repo, `compare/${base}...${topic}?expand=1`, `Compare ${topic} on GitHub`);
  if (!/^[0-9a-f]{40}$/.test(commit)) return link;
  return link + `<p>Or preview a draft PR on a separate machine with GitHub access. The base must still match this checkout.</p>` +
    `<code>nothing pr -repo ${esc(repo)} -base ${esc(base)} -at ${commit} -head ${esc(topic)}</code>`;
}
function bindProposal({ github, commit, canSubmit }) {
  if (!github) return;
  const input = $("#topic"), result = $("#compare");
  let preview;
  input.oninput = () => {
    result.innerHTML = proposalLink(github, input.value, commit);
    if (preview) preview.disabled = !result.querySelector("a");
  };
  if (!canSubmit) return;
  const { repo, base } = github;
  preview = button("Preview draft PR", async (id) => {
    const topic = input.value;
    input.disabled = true;
    let plan;
    try {
      plan = await api("git-pr/preview", { commit, topic });
    } finally {
      input.disabled = false;
    }
    if (id !== revision || topic !== input.value) return;
    modal("Review draft PR", `<h2>Review ${esc(topic)}</h2>` +
      `<p>${esc(repo)} · draft only</p>` +
      `<p>Base: ${esc(base)} <code>${esc(commit)}</code></p>` +
      `<p>Head: ${esc(topic)} <code>${esc(plan.headSHA)}</code></p>` +
      githubLink(repo, `compare/${commit}...${plan.headSHA}`, "Review this exact diff on GitHub") +
      "<p>Review the diff before submitting. Branches can move. This opens a draft, not a merge or sync.</p>");
    button("Create draft PR", async () => {
      modal("Creating draft PR", "Check GitHub before retrying if this is interrupted.");
      const pending = revision;
      try {
        const { number } = await api("git-pr/submit", { commit, topic, ticket: plan.ticket });
        if (revision === pending)
          modal("Draft PR created", githubLink(repo, `pull/${number}`, `${repo} #${number}`));
      } catch (e) {
        if (revision === pending)
          modal("Draft not confirmed", `<p>${esc(e.message)}</p>Check GitHub before retrying.`);
      }
    });
    button("Back to drift", () => action("git-drift"));
  });
  preview.disabled = true;
}
function driftView(r) {
  return (
    `<div class="item"><strong>Git set ${esc(r.gitset)}</strong><span>HEAD ${esc(r.commit)}</span></div>` +
    `<p>${esc(date(r.time))} · ${esc(r.matching)} matching · ${r.differences.length} differences</p>` +
    "<small>Read-only comparison. Reads can span changes. Check with nothing sync --preview before applying.</small>" +
    proposalView(r) +
    r.differences
      .map(
        (d) =>
          `<div class="row item"><strong>${reportLink(d.object)}</strong><span>${esc(d.result)}</span>` +
          (d.held ? '<span class="warn">Rollback paused sync</span>' : "") +
          (d.fields || []).map((field) => `<small class="sub">${esc(field)}</small>`).join("") +
          (d.recorded ? `<small class="sub">Recorded ${esc(d.recorded)}</small>` : "") +
          "</div>",
      )
      .join("")
  );
}
function rotationView(r) {
  return (
    `<p>Secret version ${esc(r.version)} · Updated ${esc(date(r.updated))}</p>` +
    (r.counts ? `<p>Leader check: ${esc(r.counts.current)} current, ${esc(r.counts.earlier)} earlier, ${esc(r.counts.unknown)} unknown, ${esc(r.counts.files)} files.</p>` : '<p class="warn">Leader check unavailable. Current use unknown.</p>') +
    "<p>Only the counts check worker heartbeats. Task details are a separate read. " +
    "Launch versions are the last reports for command and environment expansion, not proof of application reload.</p>" +
    (r.consumers
      .map(
        (c) =>
          `<div class="row item"><strong>${reportLink(c.instance)}</strong>` +
          `<small>${reportLink("Node/" + c.node)}</small>` +
          `<span>${esc(c.task || "Files")}${c.launch ? " · reported launch v" + esc(c.launch) : ""}</span>` +
          `<small class="sub">${esc(c.detail)}</small></div>`,
      )
      .join("") || "No references in nonterminal Instances.")
  );
}
function pendingView(rows) {
  return (
    rows
      .map(
        (r) =>
          `<div class="row item"><strong>${reportLink(r.object)}</strong><small>${esc(r.detail)}</small></div>`,
      )
      .join("") || "No pending work reported."
  );
}
function eventView(rows) {
  return (
    "<p>Newest first, from the last 1024 cluster events. A reused name can have several UIDs. Links open current objects.</p>" +
    (rows
      .slice()
      .reverse()
      .map(
        (e) =>
          `<div class="row item"><strong>${reportLink(e.object)}</strong>` +
          `<span>${esc(eventText(e))}</span><small>${esc(date(e.time))}</small>` +
          `<small class="sub">Index ${esc(e.index)} · ${e.object === "Raft/cluster" ? `Term ${esc(e.term)} · Member ${esc(e.memberID)}` : `UID ${esc(e.uid)} · g${esc(e.generation)}`}</small></div>`,
      )
      .join("") || "No matching events retained.")
  );
}
function auditRow(e) {
  const detail = e.term ? `Term ${e.term} · Member ${e.memberID || "0"}` :
    e.changes ? `Changes ${e.changes}` : e.uid ? `UID ${e.uid} · g${e.generation || "unknown"}` : "";
  return `<div class="row item"><strong>${reportLink(e.object)}</strong>` +
    `<span>${esc(e.actor)} · ${esc(e.action)}</span><small>${esc(date(e.time))}</small>` +
    `<small class="sub">Index ${esc(e.index)}${detail ? " · " + esc(detail) : ""}</small></div>`;
}
function auditView({ index, unavailableThrough }) {
  return `<p>Index ${esc(index)} · Retained writes, newest first. ` +
    `Admin is a shared credential. Links open current objects, including reused names.</p>` +
    (unavailableThrough !== "0" ? `<p class="warn">History may be incomplete through index ${esc(unavailableThrough)}.</p>` : "") +
    `<label>Filter by actor, action or object <input type="search" id="audit-filter"></label>` +
    `<p id="audit-count" role="status"></p><div id="audit-rows"></div><button id="audit-more">Show more</button>`;
}
function filterAudit(records, key) {
  const input = $("#audit-filter"), rows = $("#audit-rows"), more = $("#audit-more");
  const retained = records.filter((e) => !key || e.object === key).reverse();
  input.oninput = () => {
    const query = input.value.toLowerCase().trim();
    const matches = retained.filter((e) => [e.actor, e.action, e.object].some((v) => v.toLowerCase().includes(query)));
    rows.replaceChildren();
    let offset = 0;
    more.onclick = () => {
      rows.insertAdjacentHTML("beforeend", matches.slice(offset, offset + 100).map(auditRow).join(""));
      offset += 100;
      more.hidden = offset >= matches.length;
      $("#audit-count").textContent = matches.length ?
        `Showing ${Math.min(offset, matches.length)} of ${matches.length} matching writes` : "No matching writes retained.";
    };
    more.onclick();
  };
  input.oninput();
}
// Reports have their own reads. Keep them off the six-second refresh path.
async function showReport(title, path, render, bind) {
  modal(title, "Loading...");
  const id = revision;
  try {
    const data = await api(path);
    if (id !== revision) return;
    $("#fields").innerHTML = render(data);
    bind?.(data);
  } catch (e) {
    if (id !== revision) return;
    $("#fields").textContent = e.message;
  }
  button("Refresh", () => showReport(title, path, render, bind));
}
const gitManaged = (o) => o.labels?.gitset && ["Service", "Route", "Config", "Schedule", "Workflow"].includes(o.kind);
const deployment = (o) => o.kind === "Service" || o.kind === "Route";
const validID = (v) => Number.isSafeInteger(v) && v > 0;
function canPromote(o) {
  const s = o.status || {};
  return o.kind === "Route" && canaryGate(s.phase) &&
    s.generation === o.generation && s.awaiting && validID(o.version);
}
function reviewPromotion(o) {
  const { kind, name, version } = o, weight = o.status.awaiting;
  let after = "Later automatic steps can continue without confirmation.";
  if (o.status.phase === "timed")
    after = `HTTP checks or the deadline at ${esc(o.status.deadline)} can still roll the Route back.`;
  else if (o.status.phase === "verifying" && weight === 100)
    after = "HTTP checks can still roll the Route back at 100%.";
  modal(`Promote ${ref(o)} at version ${version}?`,
    `Send ${esc(weight)}% of requests to ${esc(o.spec.canaryService)}. ${after}`);
  ready(`Confirm ${weight}%`, () => ({ kind, name, action: "promote", version, weight }));
}
function timeline(o, events) {
  const groups = new Map();
  for (const e of events || []) {
    // The event window can span several lifetimes or lead this detail read.
    if (e.object !== ref(o) || e.uid !== String(o.uid) || BigInt(e.index) > BigInt(o.version)) continue;
    if (!groups.has(e.generation)) groups.set(e.generation, []);
    groups.get(e.generation).push(`<div class="row item"><strong>${esc(e.type)}${e.approver ? " by " + esc(e.approver) : ""}</strong>` +
      `<small>${esc(date(e.time))} · Index ${esc(e.index)}</small></div>`);
  }
  const note = events ? "Newest first. Events for these revisions come from the last 1024 cluster events. Reads can lag." :
    "Events unavailable. Showing retained specs only.";
  const s = o.status || {}, g = s.guard;
  const summary = [describe(o).join(" · ")];
  if (o.kind === "Route" && s.generation === o.generation && s.reason) summary.push(s.reason);
  if (o.kind === "Service") {
    if (s.generation !== o.generation) summary.push("Waiting for status for this generation");
    if (g?.uid === o.uid && (g.generation === o.generation || (g.generation + 1 === o.generation && g.result === "rolledBack")))
      summary.push(`Guard for g${g.generation}: ${g.result || "watching until " + date(g.deadline)}`);
  }
  return summary.map((line) => `<p>${esc(line)}</p>`).join("") + `<p>${note}</p>` +
    [o, ...(o.history || [])].map((h) => {
      const rows = groups.get(String(h.generation));
      return `<section><h2>g${esc(h.generation)}${h === o ? " · Current" : ""}</h2>` +
        (rows ? rows.reverse().join("") : events ? "No matching events retained." : "") + fold("Spec", h.spec) + "</section>";
    }).join("");
}
async function revisions(o) {
  const key = ref(o), showEvents = deployment(o);
  modal((showEvents ? "Deployment timeline" : "Revisions") + " · " + key, "Loading...");
  const id = revision;
  try {
    const [current, events] = await Promise.all([
      api("detail/" + key), showEvents ? api("events/" + key).catch(() => null) : null,
    ]);
    if (id !== revision) return;
    const { kind, name, uid, version, generation } = current;
    if (ref(current) !== key || o.uid !== uid || ![uid, version, generation].every(validID))
      throw Error("Cannot confirm object identity. Reopen from the latest inventory.");
    const history = current.history || [];
    $("#fields").innerHTML = `<p>UID ${uid} · Version ${version} · g${generation}</p>` +
      (showEvents ? timeline(current, events) : history.map((h) => fold("g" + h.generation + " · " + date(h.time), h.spec)).join("") || "No earlier specs");
    if (canPromote(current)) button(`Promote to ${current.status.awaiting}%`, () => reviewPromotion(current));
    for (const h of history) {
      if (current.owner || current.previewUntil || !validID(h.generation) || h.generation >= generation) continue;
      button("Review g" + h.generation, () => {
        modal(`Roll back ${key} from g${generation} to the spec of g${h.generation}?`,
          `<p>UID ${uid} · Version ${version}. This does not undo migrations or restore application data.</p>` +
          (kind === "Route" ? "<p>Restoring a Route clears staged traffic approvals. Review where requests will go.</p>" : "") +
          (gitManaged(current) ? "<p>Rollback pauses sync for this Git set.</p>" : "") +
          fold("Current spec", current.spec) + fold("Restore this spec", h.spec, true));
        ready("Roll back", () => ({ kind, name, uid, version, action: "rollback", generation: h.generation }));
      });
    }
  } catch (e) {
    if (id !== revision) return;
    $("#fields").textContent = e.message;
  }
  button("Refresh", () => revisions(o));
}
async function action(a) {
  if (a === "simulate") return simulator();
  if (a === "git-drift") return showReport("Git drift", "git-drift", driftView, bindProposal);
  if (a === "capacity") return showReport("Capacity", "report/capacity", capacityView);
  if (a === "why-pending") return showReport("Pending work", "report/why-pending", pendingView);
  const o = obj();
  if (a === "audit" && state.audit) {
    const key = o && ref(o);
    return showReport(key ? "Mutation audit · " + key : "Mutation audit", "audit",
      auditView, (page) => filterAudit(page.records, key));
  }
  if (a === "events") return showReport(o ? "Events · " + ref(o) : "Cluster events", o ? "events/" + ref(o) : "events", eventView);
  if (!o) return;
  const target = { kind: o.kind, name: o.name },
    name = ref(o);
  if (a === "pressure" && o.kind === "Node" && state.history)
    return showReport(`Pressure · ${name} · ${hours}h`, `history?group=pressure&hours=${hours}`, (r) => pressureView(o.name, r));
  if (a === "explain") return showReport("Placement · " + name, "report/explain/" + name, placementView);
  if (a === "dependencies") return showReport("Dependencies · " + name, "report/dependencies/" + name, dependenciesView);
  if (a === "rotation") return showReport("Rotation · " + name, "report/rotation/" + name, rotationView);
  if (a === "promote" && canPromote(o)) return reviewPromotion(o);
  if (a === "logs") {
    $("#terminal").hidden = false;
    syncLogs();
    $("#terminal").scrollIntoView();
    return;
  }
  if (a === "edit") return editor(o);
  if (a === "history") return revisions(o);
  if (a === "node") {
    modal(
      "Scheduling · " + o.name,
      `<p>Drain moves workloads away. Agent labels and capacity are reported by the host.</p><select aria-label="Scheduling"><option value="open">Accept placements</option><option value="cordon">Cordon · no new placements</option><option value="drain">Drain · move workloads</option></select>`,
    );
    const s = $("#fields select");
    s.value = o.spec?.drain
      ? "drain"
      : o.spec?.unschedulable
        ? "cordon"
        : "open";
    button("Review", () => {
      const mode = s.value;
      modal("Update " + name + "?", esc(s.selectedOptions[0].textContent));
      ready("Save scheduling", () => ({
        ...target,
        action: "save",
        node: { unschedulable: mode !== "open", drain: mode === "drain" },
      }));
    });
    return;
  }
  if (a === "inspect") {
    modal("Preview cleanup · " + name, "Loading");
    const id = revision,
      result = await api("change", { ...target, action: a });
    if (id !== revision) return;
    $("#fields").innerHTML = fold("Eligible now", result, true);
    ready("Collect eligible files now", () => ({
      ...target,
      action: "collect",
    }));
    return;
  }
  let fields = "This changes the live cluster.";
  if (a === "delete")
    fields = `Type ${esc(o.name)} to delete it and its dependents. <input aria-label="Confirm name" id="verify">`;
  if (a === "approve") fields = '<label>Job <input id="job" required></label>';
  if (a === "start" && o.kind === "Workflow")
    fields =
      '<label>Inputs (JSON) <input id="inputs" value="{}"></label><label>Deduplication key <input id="key"></label><label>Priority <input id="priority" type="number" value="0"></label>';
  modal(a + " · " + name + "?", fields);
  ready("Confirm " + a, () => {
    if (a === "delete" && $("#verify").value !== o.name)
      throw Error("Name does not match");
    return {
      ...target,
      action: a,
      job: $("#job")?.value,
      inputs: JSON.parse($("#inputs")?.value || "{}"),
      key: $("#key")?.value,
      priority: Number($("#priority")?.value || 0),
    };
  });
}
$("#view").onclick = (e) => {
  const d = e.target.dataset;
  if (d.action)
    action(d.action).catch((e) => ($("#result").textContent = e.message));
  if (d.hours) {
    hours = Number(d.hours);
    series = {};
    loadHistory();
    draw();
  }
};
$("#find").oninput = () => {
  closeLogs();
  draw();
};
$("#new").onclick = () => editor();
function navigate() {
  closeLogs();
  dialog.close();
  $("#find").value = "";
  draw();
  scrollTo(0, 0);
}
window.onhashchange = navigate;
document.addEventListener("click", (e) => {
  if (e.target.closest("a")?.getAttribute("href") === "#" + route()) navigate();
});
document.addEventListener("keydown", (e) => {
  if (
    e.key === "/" &&
    !dialog.open &&
    !e.target.matches("input,textarea,select")
  ) {
    e.preventDefault();
    $("#find").focus();
  }
});
refresh();
setInterval(refresh, pollSeconds * 1000);
setInterval(loadHistory, 60000);
