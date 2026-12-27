# The API

The CLI talks to the cluster over HTTP on port 4650 with `Authorization:
Bearer <token>`. Writes go to any server and are passed to the leader. Lists take
`?index=N&wait=30s` to block until something of that kind changes past N;
the answer's `X-Nothing-Index` is the next N.

| Endpoint | |
| --- | --- |
| `GET /v1/auth/can-i` | [Check permissions](#check-permissions) for the supplied bearer over TLS |
| `POST /v1/apply` (`?dry=1`, `?generation=N`) | YAML or JSON, all or nothing; with a generation, one object and only over that generation of it (409 otherwise, 0 for one that is not there yet) |
| `POST /v1/namespaces/{namespace}/apply` | Like apply, but all objects must be member Services or [isolated Jobs](cluster.md#isolated-namespaces). HTTPS with the cluster token or a [namespace administrator](#namespace-administrators). |
| `GET /v1/namespaces/{namespace}/objects/Service`, `/Service/{name}` (also `Job` when configured) | With the cluster token over HTTPS, list members with the usual selector and blocking query options or get one (404 for a nonmember). Unknown namespace returns 403. [Namespace administrators](#namespace-administrators) can make nonblocking reads only. |
| `POST /v1/apply-checked` (`?dry=1`) | JSON apply conditional on the identity and version of every object, including unchanged ones |
| `POST /v1/previews` | Cluster token or [exact plan grant](workflows.md#github-pull-request-hook) over HTTPS. Create a [PR preview](workflows.md#pull-request-previews) from JSON `app`, `pr` (number), `domain`, `image`, `ttl` (duration) and `approval` from the CLI plan. No query, 4 KiB maximum. Returns `name`, `uid`, `previewUntil` and `approval`, or 409 on a conflict. |
| `POST /v1/previews/close` | Cluster token over HTTPS. [Close one preview](workflows.md#close-a-preview-early) with JSON `name`, `uid` (decimal string) and `previewUntil` from creation. No query, 4 KiB maximum. Returns those fields and `closed: true` when committed, or 409 for a missing or changed preview. |
| `POST /v1/stage` | Cluster token over HTTPS. [Stage a build](workflows.md#stage-a-build) with JSON `action` (`prepare` or `attach`), `run`, `commit`, `route`, `host`, optional [build selection](#stage-build-selection) and, for attachment only, `ingress` (array) and optional `progressDeadline` (duration greater than `4m`). With `stageSigner`, include `signature` (standard padded base64 Ed25519 signature). Otherwise omit it. No query, 4 KiB maximum. Repeat with the plan's `approval` to write. Returns the plan with `applied` and, after attachment, the `check` revision. A blocked or stale plan returns 409. |
| `POST /v1/stage/{deployment}` | [One signed stage action](workflows.md#delegate-a-signed-stage-action) over HTTPS with the cluster token or a named promoter. Use the preview's `deployment` and the same JSON with `signature` and `approval`. Requires `stageSigner`. A changed request returns 403. |
| `POST /v1/preempt` | Cluster token over HTTPS. JSON `service` and `instance` preview [one stop](cli.md#manual-preemption). Repeat with the returned `approval` to request it. No query, 4 KiB maximum. Returns the plan with `requested` false or true, or 409 for a blocked or stale plan. |
| `GET /v1/objects/{kind}` (`?selector=a=b`) | |
| `GET`, `DELETE /v1/objects/{kind}/{name}` | `?reveal=1` shows a secret's values |
| `POST /v1/objects/{kind}/{name}/rollback` (`?generation=N`) | Restore a retained spec, by default the preceding one. Doesn't pin the object reviewed by the caller. |
| `POST /v1/objects/{kind}/{name}/restore/{uid}/{version}/{generation}` | [Reviewed rollback](web.md#deployment-timeline). For `Service` and `Route` only, also accepts a [delegated rollback](cli.md#delegate-one-rollback) over HTTPS. No query or body. Pass the current UID and version and the **earlier** generation to restore. Only user-applied objects with revision history, not previews or generated objects. Returns 404 for a missing object or revision, 409 for a stale review or a spec already current. |
| `POST /v1/objects/Service/{name}/rollback/{uid}/{generation}` | `nothing guard`: restore the previous spec only for this UID and generation of a failing fixed-size rollout. A changed identity, generation, recovery or inconclusive health check returns 409. |
| `POST /v1/scale/{namespace}/{name}/{uid}/{version}/{replicas}` | [Checked scale](cli.md#delegate-one-scale). No query or body. Requires HTTPS and the cluster token or a named promoter listed in the namespace. Returns `{"replicas":N}`, 400 for an invalid count or exceeded quota, 403 for a policy denial or 409 for a stale, managed, autoscaling or canary target. |
| `POST /v1/deploy/{namespace}/{name}/{uid}/{version}/{digest}` | [Checked update](cli.md#delegate-one-service-update). Requires HTTPS and the cluster token or a named promoter in `deployers`. Returns `{ref, action, generation}`, 400 for an invalid manifest, unchanged spec or quota violation, 403 for a policy denial or 409 for a stale or managed target. |
| `POST /v1/routes/{name}/promote/{version}/{weight}` | No body. Approve a [manual step](network.md#stage-a-canary) using the Route's `version` and `status.awaiting`. Accepts the cluster token or a [named promoter](cli.md#delegate-one-promotion) over HTTPS. Returns the new `weight`, or 409 for a stale or unready step. |
| `GET /v1/rotation/{name}/{version}` | [Check Secret rotation](cli.md#check-secret-rotation) with the cluster token or a [named observer](#named-observers). After a Raft no-op the leader samples the Secret, Nodes and Instances at one index. Returns `{name, version, current, earlier, unknown, files}` with a decimal string version and numeric counts. A missing or changed Secret returns 409. |
| `GET /v1/canary/{name}/{uid}/{generation}` | [Check a staged Route](cli.md#check-a-canary) with the cluster token or a [named observer](#named-observers). Returns `{name, uid, generation, phase, weight, confirmed}` after a Raft no-op. Check `confirmed`, not HTTP 200 or the weight. Returns 409 for a missing, replaced, changed or unstaged Route. |
| `POST /v1/schedules/{name}/run` | |
| `POST /v1/workflows/{name}/push` | [Push grant](workflows.md#push-grants) only, over HTTPS. No query. Send one JSON string (nonzero Git ID, 40 or 64 lowercase hex digits), known length up to 128 bytes. Returns `{"run":"NAME"}` with `existing:true` on deduplication, 404 if missing or 409 for a stale grant pin or conflicting build. |
| `POST /v1/workflows/{name}/run` | `{"inputs":{...},"key":"K","priority":N}` or `?input.NAME=V&key=K&priority=N`: `{"run":"NAME","existing":true,"cancelled":[...]}`, `existing` when the key came to a run going, 409 when `concurrency: forbid` holds; accepts the workflow's run token (`nothing token -run NAME`) |
| `POST /v1/workflows/{name}/run/{uid}/{version}` | [Checked start](workflows.md#delegate-one-start). No query or body. Accepts the cluster token or a named promoter over HTTPS. Creates one Run with default inputs, no key and priority zero. Returns `{"run":"NAME"}`, 404 if missing or 409 for a stale review or a conflict with `forbid` or `replace`. |
| `POST /v1/runs/{name}/cancel`, `/approve?job=JOB`, `/rerun` (`?failed=1`) | |
| `POST /v1/runs/{name}/{uid}/worker/{worker}` | [Claim a disposable builder](cli.md#provision-a-disposable-worker). Requires a running, unplaced `dedicatedWorker` Run. One claim per Run. Retrying the same identity before placement is safe. |
| `GET /v1/runs/{name}/{uid}/worker/{worker}` | Check the claim. Returns `{run, worker, phase}` as do both worker POSTs. `run` is `NAME/UID`. Cancellation reports `cancelled` immediately. |
| `POST /v1/runs/{name}/{uid}/worker/{worker}/abort` | Cancel the exact claimed Run unless already terminal. Doesn't release the claim, revoke credentials or fence the host. |
| `POST /v1/jobs/{name}/cancel` | stops a Job's tries and keeps it |
| `GET /v1/instances/{name}/logs` (`?run=&tail=BYTES&lines=N&follow=1`) | from the node, through the server. Each request resolves the name anew, then follows rotations within that log directory only. |
| `POST /v1/nodes/{name}/spec` | cordon and drain |
| `POST /v1/nodes/{name}/gc` (`?dry=1&older=24h`) | the node's gc now, through the server (`/v1/agent/gc`): `{"images":["containerd docker.io/library/nginx:latest"],"instances":[...],"workspaces":[...],"bytes":N,"errors":[...]}` |
| `GET /v1/top` | each node's CPU, memory, load and per-instance use, asked of every ready agent at once (`/v1/agent/top`); a node that doesn't answer in 3s has `error`. For a managed single run, `cgroupCPU` gives `id`, `time` and `usageUsec`; optional `cgroupMemory` is `memory.current` in bytes, not the process RSS in `memory`. See [sizing](cli.md#size-a-service). |
| `GET /v1/status` | Raft, including a `memberIDs` map from peer addresses to decimal strings when [Raft events](#cluster-events) or [auditing](#mutation-audit) are enabled on this server. The local peer list can include an uncommitted change. |
| `GET /v1/upgrade/status` | [Upgrade status](cli.md#upgrade-status) with the cluster token or an [upgrade observer](#named-observers). The leader commits a Raft no-op and returns an array of `{node, fresh}`. `fresh` means a recent heartbeat for this Node revision and term. Expiring workers must have used their current key. No object changes. |
| `GET /v1/upgrade/trial/{name}` | [Supervisor trial](cluster.md#try-a-supervisor-once) with the cluster token over HTTPS without plain fallback. After a Raft no-op the leader returns `node`, `uid`, `version`, `cordoned`, `assignments` (unfinished or lost) and `watchIndex` (latest write to a kind in the supervisor watch). No reservation. Older servers don't support this check. |
| `GET /v1/events` | [Recent cluster events](#cluster-events), optionally filtered by `object` and `since` |
| `GET /v1/audit` | [Committed mutations](#mutation-audit) after an optional `since` index, cluster token only |
| `GET /v1/metrics` | Prometheus text: `nothing_raft_*` (leader, peers, failure tolerance on the leader), `nothing_node_ready`, `nothing_instances` by owner and phase, `nothing_instance_restarts` per instance, `nothing_service_replicas`, `nothing_unplaced`, `nothing_job_phase` and `nothing_job_finished_timestamp_seconds` (by `name`, `schedule` and `phase`, and `workflow` and `run` for a run's), `nothing_run_phase` and `nothing_run_duration_seconds` (by `workflow`, `run` and `phase`), `nothing_workflow_last_success_timestamp_seconds`, `nothing_schedule_last_run_timestamp_seconds`, `nothing_pool_machines`, `nothing_pool_estimated_hourly_milliusd` and `nothing_pool_budget_hourly_milliusd` for [budgeted Pools](pools.md#growth-limits) by `pool`, and with `tls` `nothing_tls_certificate_not_after_seconds`; scrape with the scrape token (`nothing token -scrape`) as a bearer token |
| `GET /v1/targets` | Prometheus HTTP service discovery: each server's `/v1/metrics` (job `nothing`, with `__scheme__` `https` when the cluster has `tls`, so the scraper needs the CA), and each ready instance of a service labelled `metrics: PORT` (plus `metricsPath: some/path` when it isn't `/metrics`), with `job` the service, `instance` the node and `role_ROLE` for its roles; `?nodes=PORT` adds every ready node as job `node` at `IP:PORT`, for node_exporter, with its labels as `label_KEY`, only those `nodeSelector=a=b,!c` matches when given |
| `POST /v1/snapshot` | Leader only, over TLS with the cluster or backup bearer token. No request body. Returns a sensitive Raft checkpoint (see below). |
| `POST /v1/raft/join`, `/v1/raft/remove` | `{"id":"host:port"}`, on the leader |
| `POST /v1/certificates` | `{"request":"PEM","days":N}`: a node's request signed by the CA in the Secret `cluster-ca` (`nothing cert issue`, [agent renewal and `nothing cert renew`](tls.md#scheduled-renewal)). Requires the full cluster token. |
| `POST /v1/kv`, `/v1/kv/keepalive` | the etcd gateway's writes, on the leader |
| `/v1/nodes/{name}/heartbeat`, `/status`, `/v1/watch` | the agents' side |

Ingress agents can include `canaries` in a heartbeat for
[measured Routes](network.md#check-http-traffic-before-promotion). Each
entry identifies the observation (`window`) and counter lifetime (`stream`)
with elapsed nanoseconds (`elapsed`) and cumulative `requests`, `errors`
and `slow` counts. The leader keeps these in memory, not in Node status or
snapshots. Only the Route decision goes through Raft. With `observe` on
100%, `status.phase` is `verifying` throughout the plan instead of
`measuring`. With `canaryMetrics.progressDeadline` the phase is `timed`
and the Route's `status.deadline` is the UTC cutoff for the whole plan.
A `canaryStep` at 100% starts the last check. Wait for
`canaryPromoted` or `canaryRolledBack` for its result.

[Scoped workers](cluster.md#scoped-workers) can check their permissions,
POST their own heartbeat and status and GET their assignment watch over TLS.
For heartbeats, reports and watches, a follower forwards the original
credential for the leader to check. With
[expiring credentials](cluster.md#expiring-worker-credentials), the leader
checks again after reading the body or waiting for a watch. A revoked or
expired key returns 401 at these checks, including for an unchanged watch.
A queued heartbeat or status write can return 409 if the key expires or
that server observes a key file change before Raft append. After a leader
change or key rotation the worker must heartbeat with its current key
before it can receive new placements. It can still watch existing assignments.
A [network enrollment](cluster.md#network-enrollment) needs a first
heartbeat to create the Node before watch or status (otherwise 403).
Its `status.enrolled` stays set after revocation. It marks how the Node
registered, not whether the credential is still valid.

The three worker claim requests require HTTPS, the cluster token, a
workspace-only worker network and leader quorum. No body or query. Use
the enrolled name from `worker.key`. The claim records `spec.worker`,
not a credential or an IP reservation. A stale UID or competing identity
returns 409. Claim and read also reject a missing or replaced Workflow.

A [one-run worker](cluster.md#one-run-workers) gets a full watch even
with `unchanged=1`. Only assignments for that node and Run name/UID are
visible. Finished attempts retain the workspace but grant no source keys;
lost attempts are omitted. When the workspace Run isn't running, is
cancelled, needs a claim or has selected another node, a valid key gets an empty watch
and 403 for heartbeat and status. `auth can-i` checks the operation, not
whether the Run is active.

A [rescue supervisor](cluster.md#survive-one-supervisor-crash) reports
`status.rescue` as `waiting`, `sent`, `deferred` or `consumed` in heartbeats.
This optional field is independent of `idleUpgrade` and isn't part of
an upgrade observer's response.

A supervisor considering an [idle upgrade](cluster.md#upgrade-an-idle-supervisor)
adds `?idle=1` to its own heartbeat. The leader commits a Raft no-op before
returning `idle` and the store `index` alongside `ok`. This is a point-in-time
check, not a reservation. Older servers omit the fields, which defers the exit.
A supervisor can still defer after `idle: true`, for example if proxy traffic
arrived during the check. `idleUpgrade: traffic` reports that local wait.

With [fleet mode](cluster.md#upgrade-idle-supervisors-in-sequence) the
heartbeat reports `fleetOnly: true` and the request adds `&fleet=VERSION`.
An exit requires `idle: true`, a current index and an exact `fleet` echo.
The leader checks the committed Job target and health after the barrier.
The Job reserves the target against new Jobs, not Service placement.

YAML `POST /v1/apply` expands [Workflow variants](workflows.md#reuse-a-workflow)
before checking names and generations. For JSON, including checked apply,
send one ordinary Workflow per name. Each needs its own `expect` entry on
checked apply.

## Task launch versions

With `reportSecretVersions: true` on a node, an Instance's
`status.tasks.<task>.secretVersions` maps Secret object names to the numeric
`version` used to expand that task's command and environment at launch.
Compare only for a task reported running on a nonterminal Instance. The map
has no Secret keys, values or digests. It doesn't cover rendered files.

An absent entry is unknown. The map is omitted for a task that expands more
than 16 distinct Secrets, or for all tasks if the Instance has more than 16
tasks including `main`. These limits bound status size, not what can run.
See [Check Secret rotation](web.md#check-secret-rotation) for interpretation.

## Checked apply

Send an array of manifests and an `expect` entry for each `Kind/name`:

```json
{"objects":[{"kind":"Config","name":"web","spec":{}}],"expect":{"Config/web":{"uid":12,"version":42}}}
```

Zero for both fields requires absence. The leader compares the last write,
including status and label changes, not just the generation. `?dry=1`
returns the usual apply results without writing or reserving anything.
For a write the leader rechecks the full set before appending the atomic
batch. A conflict returns 409. Read again rather than dropping conditions
or falling back to `/v1/apply` on older servers.

- `repository` is a `{"uid":12,"version":42}` match on the
  [Repository](cli.md#repository-policy) named by `gitset`. Include a full
  `gitCommit` and omit `members`. Required on Git writes to a set with a
  policy. The leader checks identity, version and mode before append.
  `report` blocks writes, `approval` takes the caller's commit and `sync`
  requires `approvedCommit`. A stale pin conflicts even on a dry run;
  dry comparisons without a pin remain available.
- `gitset` names the inventory for [drift](cli.md#git-drift). Manifests must
  carry that label. Existing objects must belong to that set and have no
  owner. Extra Services, Routes, Configs, Schedules or Workflows with the
  label block the write.
- `gitCommit` with `gitset` records the caller's full lowercase 40- or
  64-digit hex ID on the objects. The API doesn't access Git or verify
  the source. The [optional leader loop](cli.md#agent-reconciliation)
  checks the branch before calling this API. Don't combine it with `members`. `sourceOnly: true` on a
  `changed` result means just source metadata changes. A spec rollback
  sets `gitHold` on a Git object. Dry results report the prior hold; any
  held object blocks the whole Git write (409) unless `gitResume: true`
  accompanies `gitCommit`. See [Git sync](cli.md#git-sync).
- `members` is for scaling one Service. It maps sampled Instance names to
  the same `uid` and `version` pairs. A change to the sampled replicas or
  a rollout that is no longer ready blocks the write. A Route that names
  the Service on either side of a canary split also blocks it, including
  when the split appeared after the sample.

## Check permissions

`GET /v1/auth/can-i?action=run&resource=workflow%2Frelease` takes a single
`Authorization: Bearer <token>` header, exactly one `action` and `resource`
([supported pairs](cli.md#check-permissions)) and no body. Requires TLS
and a configured cluster token. The answer is `{"allowed":true}` or
`{"allowed":false}` with `Cache-Control: no-store`. Invalid and expired
tokens get the same `false` as an out-of-scope operation. Malformed
requests and unsupported checks get an HTTP error instead.

Every credential can check its own scope, including those otherwise
limited to one endpoint. This checks only the answering server's current
policy. It never forwards the request, reads the object or grants access.
The real request still has to pass all checks. If `operatorRolesFile` is
set, named observers and promoters also need a current [role binding](cluster.md#operator-roles).
A revoked or unbound token gets `false` here and HTTP 401 on the actual
request. A policy change while planning a write can return 409.

## Service accounts

[Service account grants](cli.md#service-accounts) require HTTPS without
plain fallback and a current `serviceAccount` binding. They use the named
observer or promoter prefix and a `~serviceAccount` suffix. The signature
covers the binding, role permissions and exact path. Only one monitoring
GET without a query or one version and digest pinned deploy POST is allowed,
plus the scope check above. Deploys also require audit and namespace
permission, and record the account as approver. Removing the binding,
changing its role or cutoff, or revoking the complete bearer blocks access.
Restoring an old binding can reactivate an unexpired grant.

## Namespace administrators

A [namespace grant](cli.md#administer-one-namespace) signs the name,
issue and expiry times and `admin/NAMESPACE` under the cluster token.
Send the `namespace-admin-v1.` bearer over HTTPS only. Every request
requires the matching operator role, configured namespace, audit enabled
and no plain fallback. Followers forward writes with the original bearer.
The leader checks policy again and checks expiry before appending.

Outside `auth can-i`, only the three namespace endpoints above accept it.
Use literal paths. GET allows `selector`, `index=0` and `wait` (ignored),
each at most once. POST allows no query or `?dry=1`. Wrong paths,
nonmember reads and invalid credentials return 401. A nonmember in a
batch fails the whole apply with 400. A managed target returns 409.
Isolated reads omit history and incompatible objects. The worker watch
requires `sandbox=1` on a reserved worker (403 if missing). This prevents
accidental use of an old agent, not impersonation by a credential holder.

## Named observers

`nothing observer mint [-ttl 15m] [-allow READ,...] NAME` writes one bearer token to stdout.
Mint it locally with the cluster token from `NOTHING_TOKEN` or a readable
agent config. No request goes to a server. For example, with the cluster
CA and only HTTPS server addresses configured:

```sh
observer=$(nothing observer mint -ttl 10m on-call) &&
  NOTHING_TOKEN="$observer" nothing raft
unset observer
```

Use a lower-case DNS label of at most 63 characters for the name. The
lifetime defaults to 15 minutes and must be whole seconds from `1s` to
`1h`. The server checks the HMAC-SHA256 signature, name, issue time and
expiry against its cluster token and clock. Keep clocks in sync. A worker,
scrape or run token can't sign a credential the server will accept.

Send the token only in `Authorization: Bearer <token>` over HTTPS. Keep it
out of logs and URLs. By default it can
read `GET /v1/status`, `GET /v1/metrics` and `GET /v1/targets` but not
cluster events, upgrade status, canary results or rotation counts. The name identifies
the credential, not the person holding it.

`-allow` replaces the defaults. List one or more of `status`, `metrics`,
`targets`, `events`, `upgrade/status`, `canary/NAME/UID/GENERATION` and
`rotation/NAME/VERSION`, separated by commas without spaces. No duplicates.
Include at most one pinned read (one canary or one rotation, not both).
Use positive decimal numbers without leading zeros.
The server verifies the exact list as part of the signature. Older
servers reject tokens with a list. Upgrade all servers before using it.

See [Delegate read access](cli.md#delegate-read-access) for an example.

Apart from checking permissions, each listed read permits `GET /v1/READ`
with a literal path and no body. Only `events` accepts a query: `since`
and `object` at most once each. These are filters, not access controls.
An events observer can see the whole retained history, including Secret
names, approver names, recorded scheduling decisions and Raft terms
and member IDs.
No object reads, Secret values, logs, watches or writes.

An `upgrade/status` observer can see every Node's name, kind, revision,
drain flag, readiness, three version labels, idle upgrade report and
heartbeat freshness. Only the cluster token gets full Node objects.
A `canary/NAME/UID/GENERATION` observer gets just that revision's result,
not the Route, the backend identities or the reason for a hold or rollback.
A `rotation/NAME/VERSION` observer gets just the Secret name, version and
aggregate counts, not task names, templates, keys or values. For all three
reads a follower forwards the credential over HTTPS for the leader to
verify again. These grants don't work with plain HTTP fallback.

## Stage build selection

`POST /v1/stage` and `POST /v1/stage/{deployment}` accept three optional
fields on both `prepare` and `attach`:

- `workflow`: Workflow name (default `build`). For example, Run 7 of
  `build-prod` must be named `build-prod-7`, have owner `Workflow/build-prod`
  and specify `build-prod` in `spec.workflow`.
- `jobs`: five distinct job names in checkout, test, build, package and
  archive order. The default is `["checkout","test","build","package","archive"]`.
  The fourth job's `sha256` output must be a nonzero SHA-256 digest in
  lowercase hex.
- `migration`: a sixth, distinct job name. Staging checks its success. It
  doesn't run migrations or undo them on traffic rollback.

All selected jobs must exist in the same successful workspace Run for the
exact commit (`inputs.ref`). The leader checks the Run's saved job definitions
and status, not the current Workflow. Wait-only, skipped and failed jobs don't
count. Review the definitions and package independently.

Pass the same `-workflow`, `-jobs` (comma-separated, no spaces) and `-migration`
options to `stage statement`, `publish`, `prepare` and `attach`. With no options
the statement stays `nothing stage v1`. Any selection, including explicit
defaults, changes the first line to `nothing stage v2`. After the unchanged
`run`, `uid`, `workflowGeneration`, `commit`, `sha256`, `host` and `route`
lines, append only the supplied fields in this order, one space between label
and value and a newline after each line:

```text
workflow build-prod
jobs clone,verify,compile,pack,save
migration migrate
```

Use the operator's trusted `stageSigner.publicKey` for `publish`, never a key
from the build. Both the leader approval and the deployment digest bind the
selection. Repeat it unchanged when approving each action.

## Named promoters

A `promoter-v1.` bearer credential signs a name, issue and expiry times
and one exact path with HMAC-SHA256 under the cluster token. That path
is a Route promotion, a checked `Service` or `Route` restore, a checked
Service scale or update, a checked Workflow start or one signed stage action.
Apart from checking permissions it permits only that HTTPS POST. Use the
literal path, including the case of the kind, with decimal numbers without
leading zeros and no query. Only deploy and stage take a body. Both require
`Content-Length`. Deploy takes a JSON string containing the standard padded
base64 encoding of the exact YAML file (up to 1 MiB decoded, 1398106 bytes
on the wire). Its digest is lowercase SHA-256 of the decoded bytes. Stage
takes up to 4096 bytes. Its path includes the lowercase SHA-256 of the approved
request encoded as compact JSON in field order `action`, `run`,
`workflow`, `jobs`, `migration` (omit each unset field), `commit`, `route`,
`host`, `ingress` (omit if empty), `progressDeadline` (omit if
unset, otherwise use Go duration formatting, e.g. `30m0s`), `signature`,
`approval`.
The server decodes and re-encodes the request before checking that digest.
A follower forwards the credential over HTTPS. The leader verifies it again
and checks expiry before appending to Raft. Expiry doesn't cancel an entry
already appended. A successful write changes the object's version, so
replay fails. A stale version requires fresh review and a new token.

## Mutation audit

After upgrading all servers, set `tuning.audit: true` on each to keep the
last 4096 records separately from cluster events. Off by default. The
proposing leader records the actor and UTC time in Raft. Replay uses those
values, not local configuration or time. Snapshots retain the window.
Disabling recording doesn't erase it. Older binaries can lose records on
snapshot or replay, so don't mix versions when relying on the history.

`GET /v1/audit` requires the cluster token and a leader with quorum. It
returns `{index, unavailableThrough, records}` in apply order, with
`Cache-Control: no-store`. `index` matches `X-Nothing-Index`. Without a
cursor you get whatever remains, which can start partway through a batch.
`?since=41` returns only records after 41. A cursor below
`unavailableThrough` gets 410, including when records were evicted, a
write wasn't audited or a restored record couldn't be read safely. A cursor
ahead of the leader gets 503. A leader with auditing off returns 409.
See [export](cli.md#export-the-audit-trail) for archiving outside the cluster.

Each record includes `index`, `time`, `actor`, `action` and `object`:

- Object writes include `Kind/name`, `uid` and `generation`. Actions are
  `create`, `put`, `status`, `delete` and `rollback` (manual generation
  changes). Only applied operations count, including successful operations
  in a partially rejected batch. `admin` means the shared credential,
  including trusted agents and the web UI, not an individual operator.
  Scoped credentials use `admin/NAME`, `promoter/NAME`, `worker/NODE`,
  `push/NAME` or `run/WORKFLOW`.
  `X-Nothing-By` isn't an identity. Internal writes use `controller`.
- `kv` records `txn`, `grant` and `revoke` against `KV/cluster`. `changes`
  counts keys written or removed and leases granted or removed, not reads.
  No keys, values or gateway usernames.
- `raft` records elections and voter changes on `Raft/cluster` with `term`
  and `memberID`, even when `raftEvents` is off. `recovery` records the
  replacement cluster's reset writes and a final `recover` marker when
  the source snapshot carried an audit trail.

This covers replicated mutations, not failed attempts, local operations,
external side effects or reads. It excludes request bodies, tokens, object
contents and free-form messages. It isn't a tamper-proof archive.

## Cluster events

`GET /v1/events` requires the full cluster token or a [named observer](#named-observers)
with `events` over HTTPS. Anonymous reads never include events. It returns
a JSON array in apply order, oldest first. A record looks like this:

```json
{"index":42,"time":"2026-03-01T12:00:00Z","object":"Instance/web-1","uid":37,"generation":1,"type":"ready"}
```

- `?object=Service/web` matches that kind and name, including earlier
  objects of the same name. `uid` identifies the lifetime.
- `?since=41` returns indexes strictly greater than 41. Use the response's
  `X-Nothing-Index` for the next read. One batch can have several events
  at the same index. A server behind the cursor returns 503. `since`
  also accepts an RFC3339 time or a duration
  like `30m` relative to the server clock, including the cutoff time.
- Combine both filters, for example
  `nothing events --since 30m --object Service/web -o json`.

The last 1024 events across objects and Raft survive snapshots.
Older snapshots start with an empty history. This isn't an audit log:
older entries drop off even if a reader hasn't seen them.

`created`, `deleted` and `spec` mark object and generation changes. Other
entries mark phases (`running`, `failed`, `succeeded`, etc.), `ready`,
`notReady`, `restarted`, Instance `preemptionRequested`, Node `pressureChanged`, rollout guard changes (`rolloutStarted`,
`rolloutReady`, `rolloutIncomplete`, `rolledBack`), staged Route changes
(`canaryStep`, `canaryApprovalNeeded`, `canaryApproved`, `canaryPromoted`,
`canaryRolledBack`) and controller progress (`status`). Only delegated
`canaryApproved`, `manualRollback` and Run `created` events include
`approver`, the signed credential name.
A leader's rollout guard records both `spec` and `rolledBack` at the
new generation. A manual rollback that changes the spec records `spec`
and `manualRollback` at the same index. Upgrade all servers to see the
latter consistently. Events use the batch timestamp and contain no specs,
labels, Secret values, outputs or status messages.

With [`decisionEvents`](cluster.md#servers) enabled, the leader also
records `decision` and, for Instances and maintenance Jobs, `node`:

- Instance `created` or `spec`: `placed` when assigned to run. A stop
  request has a category such as `drain`, `nodeDown`, `preempt`, `move`,
  `replace` or `scaleDown` (`stop` when unknown). These are requests,
  not proof that the process started or stopped.
- Instance `restarted`: the supervisor reports `status.restartCause` on
  the last counted restart, even if event recording is off. If the count
  jumps, only that cause appears: `exit`, `inputsChanged` (file, env or
  command), `liveness` or `oomObserved` (an OOM in the same cgroup, not
  necessarily that task). Older supervisors don't report a cause.
- Node `spec`: `drain`, `cordon` or `enable` when the flags change.
- Job `maintenance`: the [step](objects.md#rolling-maintenance) assigned
  and its target, not necessarily the node running the check. Waiting at a
  health gate doesn't count as dispatch. Fleet upgrades don't assign an
  Instance. They record `restart` or `settle` when the committed target
  or stage changes. `node` is the target. These mark progress through the
  checks, not proof of a restart. Check the Job for the result.

With [Raft events](cluster.md#servers) enabled, `?object=Raft/cluster`
selects `leaderElected`, `voterAdded` and `voterRemoved`. These use the
first committed entry of a leader's term or the configuration entry itself,
not a separate write. `time` is proposal time, not commit time. A timeout
can still result in a committed change. Uncommitted proposals, retries that
change nothing, learners and initial seed lists don't create events.

`term` is the entry's term. `memberID` is the decimal string used by the
etcd gateway for the elected leader or changed voter. It's derived from
the advertised address, so reusing an address reuses the ID. `uid` and
`generation` are zero. `Raft/cluster` is a filter, not a writable object.

## Online snapshot

`POST /v1/snapshot` requires a TLS cluster, a TLS connection and one
`Authorization: Bearer <token>` header. Use the cluster token or a
[backup credential](cli.md#scheduled-backups). Apart from checking
permissions, the latter works only on this literal path without a query,
on a TLS-only server with the static digest or a matching unexpired
`backupKeysFile` entry. The server hashes the whole token including its
`backup-v1.` prefix, not the `Bearer ` or a trailing newline. It reads
the file at authorization and again before sending the checkpoint. It
never forwards this credential. Followers return 503 rather than proxying or
redirecting. Try another configured HTTPS server, never a redirect target.

The leader commits a no-op to confirm quorum, then captures the applied
index, its term, the voters at that index and the corresponding store.
No-ops and membership changes can leave the store index behind the Raft
index. The response is a `snapshot.json` file (`application/octet-stream`,
`Cache-Control: no-store`), not the log or an encrypted archive. A checkpoint
over 128 MiB returns 413. Only one export runs at a time per server (429
if busy), with a two-minute write deadline. Treat the entire body as sensitive, including KV
data and sealed Secrets. Don't log or save it in plaintext. Use
[`nothing snapshot save -online`](cli.md#snapshots) to encrypt it locally.
