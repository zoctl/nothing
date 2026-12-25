# Objects

Unknown fields are errors, and `nothing check` reads files without a
cluster. `examples/` has a service behind the ingress with a secret
(`web.yaml`), a container on a volume (`registry.yaml`), a nightly backup
(`backup.yaml`), one exporter per node (`node-exporter.yaml`), a
release workflow (`workflow.yaml`, `docs/workflows.md`) and a job queue
(`queue.yaml`).

Runs are processes (`exec`) or containers: containerd through `ctr` on
Linux, and Apple's `container` on macOS. A run with an `image` takes
whichever the node has; `runtime:` picks one. In a container, `exec`
replaces the image's entrypoint and command; `args` alone go to its
entrypoint in place of its command, as with `docker run`. A containerd
container may open as many files as Docker allows (up to 1048576, not
`ctr`'s 1024): the agent names itself as `ctr`'s runc, through the link
`runc` in its data directory, and raises the limit before runc starts it.

## A service or job

```yaml
kind: Service
name: web
labels: {team: web}
spec:
  replicas: 2
  placement:
    nodes: {ssd: "true"}       # must match
    prefer: {zone: a}          # counts in favour
    spread: node               # no two on one node
  rollout: {surge: 1, unavailable: 0, minReady: 10s}
  ports: [http, "metrics:9100"]  # dynamic, or fixed with :N
  run:
    exec: local/web -listen :${port.http}
    fetch: [{url: https://example.com/web.tar.gz, sha256: ..., unpack: true}]
    # to: a directory (local by default), as: a file name in place of the URL's
  sidecars:
    - {name: proxy, image: docker.io/library/nginx:1}
  env: {DATABASE_URL: "${secret.web.databaseURL}"}
  files:
    - {path: local/app.conf, content: "peer ${node.ip}", onChange: SIGHUP}
  volumes: [{volume: pgdata, path: /data}]
  ready: {http: /healthz}       # or tcp: true
  alive: {http: /healthz, failures: 3}
  roles: {primary: {http: /primary}}  # primary.web.nothing while it passes
  resources: {cpu: 250, memory: 128, limit: {cpu: 1000}}
  stop: {signal: SIGINT, timeout: 30s}
```

`${...}` takes `secret.NAME.KEY`, `config.NAME.KEY`, `port.NAME`,
`node.ip`, `node.name` and `instance.name`. An instance whose secret or
config is missing waits for it. When a value changes, a run whose env or
command line used it restarts, and a file follows its `onChange`
(`restart`, `none` or a signal). Every run also gets `NOTHING_INSTANCE`,
`NOTHING_OWNER`, `NOTHING_NODE`, `NOTHING_IP`, `NOTHING_DIR`,
`NOTHING_RUN`, `PORT_<NAME>` and `HOST_PORT_<NAME>`.

`stop` is the signal a run gets (SIGTERM) and how long it has before it's
killed (30s). A run that's still there after that is named in the agent's
log, since it holds up its service's update and its node's drain by that
long every time. An image's first process only gets the signals it
handles, so one that handles none wants `stop: {signal: SIGKILL}`.

A run has ended when its process exits, with that exit code. Whatever it
left in the background is killed with it, and output those still held is
read for 5 seconds more.

A Job takes `retries` (2), `backoff` (10s, doubling), `deadline` for each
try, `every` (once on each node that fits) and `priority`: pending jobs
are placed the highest priority first, so when room is short the
important ones get it. Priority never stops a running instance.

For rolling work use `every: true, parallel: 1` on a Job or a Schedule's
`job`. A positive `parallel` admits that many nodes at once in name order.
Retries and backoff hold their slot. When a node exhausts its retries no
new node starts; the rest in flight finish. Zero (default) runs on all
eligible nodes together. In a workflow matrix `parallel` limits combinations
instead. Schedule `concurrency` controls overlapping runs, not nodes.
Only schedulable nodes participate at admission. This isn't an offline
queue or an exactly-once guarantee. Use idempotent commands, `retries: 0`
for disruptive changes, and check recovery before returning success.

Each change of a spec is a new generation; `rollback` applies an earlier
one's spec as the next generation. A rollout with nowhere to surge to (a
fixed port or `spread: node` with the old instances on every node that
fits) replaces them in place instead, one at a time, whatever
`unavailable` says, unless that would break `minAvailable`.

Set `spec.minAvailable` to an integer to protect a Service against voluntary
stops. Zero or omitted leaves the default behaviour unchanged. The maximum
is `replicas` (default 1), including for `stable`. A positive floor isn't
supported with `every`, which has no fixed replica count. For example:

```yaml
kind: Service
name: api
spec:
  replicas: 3
  minAvailable: 2
  rollout: {surge: 1, unavailable: 1, minReady: 10s}
  run: {exec: api}
```

Drains, rollouts (including in-place fallback) and moves share the same
floor. Only wanted instances on answering nodes that have been ready for
`minReady` count. Stopping an unavailable instance costs nothing. A real
maintenance update or reboot must leave enough ready off the target node;
a dry run doesn't spend the budget.

A blocked Service or maintenance Job reports `minAvailable` in
`status.message` and retries. A drain can start replacements within the
surge limit. Add capacity, restore readiness, cancel the drain or lower
the floor to unblock it. Stable ordinals can't surge: a floor equal to
`replicas` prevents even a one-at-a-time stable rollout.

This doesn't prevent failures, lost nodes, deletion or explicit removal
of stable ordinals on scale-down. To scale below the floor, lower it in
the same spec. Upgrade all servers before relying on the budget.

Placement never moves a running instance. Two things do, both the same
way: an extra instance starts on the new node and the old one stops once
it's ready.

When every replica of a service with `prefer` is ready and one runs off
the preferred nodes, and a preferred node has been ready for 5 minutes,
one moves there. That's at most once an hour unless a preferred node
came back since, so a service that likes a spot machine returns to it
after a preemption.

The cluster also rebalances itself, so services spread out again after
a lost node comes back or a new one joins. One of a service's
instances moves to a node with two fewer of that service's instances, or
one fewer and two fewer instances of services in all, that's been ready
for 5 minutes and is as preferred. That happens one move at a time across
the cluster, only while nothing else is changing. Services with
`volumes`, whose data stays where it is, or with `surge: 0`, which
can't run an extra one, never move this way. Like placement, it counts
instances, not cpu or memory, and it leaves `every` and `stable`
services alone.

## Service partitions

By default, a supervisor that loses contact with the cluster keeps its
Services running. To stop one locally instead, set `spec.partition.stopAfter`:

```yaml
kind: Service
name: consumer
spec:
  partition: {stopAfter: 20s}
  run: {exec: consumer}
```

Use a duration of at least `1s`. Omit `partition` to keep running. Jobs
and `offline: true` Services can't use it. Allow time for elections and
slow requests: the clock starts when the supervisor asks the leader to
confirm the assignment, not when the reply arrives.

At expiry the supervisor withdraws readiness and roles locally and starts
the usual stop sequence, including sidecars. It won't restart the instance
until the leader confirms it's still wanted here. This is a [local stop,
not hard fencing](cluster.md#partitions).
## Rolling maintenance

For a command that can reboot its host, use a standalone Job or a
Schedule's `job` with `concurrency: forbid`. Upgrade all servers before
applying one. A plain `every` Job can't distinguish a lost process from a
successful reboot.

```yaml
kind: Job
name: patch-preview
spec:
  every: true
  parallel: 1
  retries: 0
  deadline: 20m
  maintenance:
    nodes: [node2, node1, node3]
    voters: 3
    primaryService: database
    window: 2h
    recovery: 10m
    dryRun: true
  run: {exec: /usr/local/libexec/patch-host}
```

Provide the exec on every listed node. The first is the canary. Then
nothing prefers non-primaries and, within each group, Raft followers.
`primaryService` is optional. When set, exactly one instance must have the
`primary` role and be in the inventory. Before each step all listed nodes
must fit, all Services must be settled, all `voters` must have answered
recently and copied the committed log, and no other Job may be running
on those nodes.

Once the first assignment for a target commits, no new Job attempt can
start on that target until the controller releases it, including while
it waits for a reboot or recovery. A check on a separate primary also
reserves that host for the check. Services and existing attempts continue.
Jobs (including workflow steps) can start elsewhere. An `every` Job waits
for the reserved node rather than counting it as done.

A failed or cancelled update or a requested reboot can keep the target
reserved until the window closes. A command still stopping also holds its
host until it finishes. Schedule history cleanup waits for release.

The command gets `NOTHING_TARGET`, `NOTHING_MAINTENANCE` (the step),
`NOTHING_BOOT_ID` (from update), `NOTHING_DRY_RUN` (`true` or `false`)
and `NOTHING_START_BY` (UTC RFC3339). Fail closed on missing or expired
instructions. In order:

1. `preflight` checks dependencies on the primary, or target if none configured.
2. `update` on the target writes `bootID=<lowercase UUID>` and
   `reboot=true` or `reboot=false`, one per line, to `NOTHING_OUTPUT`.
3. If requested, `pre-reboot` repeats preflight and `reboot` on the target
   checks the boot ID before requesting a restart. `dryRun` skips these
   two steps. The command itself must simulate updates in dry runs.
4. `verify` on the target writes `bootID` again. It must change if and
   only if a reboot was requested and not simulated. Even a lost reboot
   report needs this proof. `postflight` repeats the dependency checks
   before the controller records the target as complete.

The cursor and assignment commit together in Raft. `status.maintenance`
shows progress. A concurrent maintenance run fails. `window` starts at
scheduled time or manual creation, not when a late leader gets to it.
Allow room for `deadline` per update and `recovery` for health gates
(longer than a heartbeat TTL). A failed step stops the run. Cancel to
stop after an in-flight update, not to retract a reboot already issued.
Inspect the host before starting a fresh Job. Don't edit or delete active
runs or their Schedule. This isn't fencing: guard destructive steps against
replay locally, even with retries off.
## Offline services

`offline: true` opts a host-local Service into startup without a server.
Use `every: true` or pin one replica with `placement: {nodes: {name: node1}}`
and `rollout: {surge: 0, unavailable: 1}`. Use a locally installed exec
command, no fetch, sidecars, volumes, roles, stable ordinals or Secret or
Config references. Jobs never replay from this cache.

The supervisor keeps only the last wanted local assignments in mode 0600
`offline.json` in the data directory, without status or secret objects.
Keep credentials out of literal specs. A disconnected node cannot know about
later deletions or moves. Use only for services safe to run until reconnect,
not databases or other single writers. Stop supervision and remove the file
before repurposing a disconnected host.

## Resources

`resources` is what an instance reserves: `cpu` in millicores and
`memory` in MiB. Placement only puts it on a node with that much left of
what the node offers, and pools size their machines from it. On a Linux
node with cgroup v2 it's also what the instance is held to:

| Field | On the node |
| --- | --- |
| `memory` | the most it may use, page cache included, with no swap: past it the kernel kills a process, and the instance says `out of memory, past its limit of N MiB` |
| `cpu` | its share of a busy node (`cpu.weight`, a tenth of the millicores); an idle node lets it use more |
| `limit.memory` | a cap above the reservation, for a run that bursts: it's placed by `memory` and killed past this |
| `limit.cpu` | a cap: throttled past it, idle node or not |

An instance without `resources` has no cap. Every run of an instance,
sidecars too, shares its cgroup, and anything a run starts stays in it:
the agent gives each instance one under its node's (`/nothing/<node>/`,
the agent's `cgroup`) and each run one inside that. containerd's runs
take theirs through `ctr --cgroup`. A node whose kernel has no memory
controller (Raspberry Pi OS turns it off unless `cgroup_enable=memory`
is on the kernel's command line) holds instances to CPU alone; `nothing
get nodes` shows which under `LIMITS`. An agent that can't make the
cgroups (not root, cgroup v1) logs it and runs everything without limits.

On macOS the exec runtime has no limits. Apple's `container` runs each
container in a VM: it gets `limit.cpu` rounded up to whole CPUs and the
memory cap, no less than the 200 MiB the CLI takes, with its kernel in
it.
