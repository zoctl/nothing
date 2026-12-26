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

For a stateless Service, [`spec.autoscale`](cli.md#leader-autoscaling)
sets replica bounds, demand targets and schedules. A matching server pin
is required even for a preview.

A Service can set `stop: {drain: 10s, signal: SIGTERM, timeout: 30s}`.
When the supervisor sees a stop request for a ready instance, it clears
readiness and roles and waits up to 10s before signalling the main run.
The usual 30s timeout starts at the signal. This gives [requests time to
finish](network.md#draining-requests). Include both waits and the time to
stop sidecars when setting rollout deadlines and node drain timeouts.

To signal sooner when the application reports no active sessions, add
`drained: {http: /drained, port: admin}` under `stop` with a declared
`admin` port. Only return HTTP 204 when refusing all new work too.
See the [probe contract](network.md#draining-requests).

`drain` is off by default (zero), otherwise 1s to 5m. It can't be combined
with `partition` or `offline`. The wait doesn't apply to restarts or
unready instances. Supervisor shutdown, instance removal, replacement,
loss or main process exit cuts it short. Upgrade servers and supervisors
first. The instance being stopped must already have the setting, so the
rollout that adds it won't delay stops of the old replicas.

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

Each spec change starts a new generation. Use a [checked rollback](cli.md#checked-rollback)
to apply an earlier spec as the next generation only if the object is
unchanged since review. A rollout with nowhere to surge to (a
fixed port or `spread: node` with the old instances on every node that
fits) replaces them in place instead, one at a time, whatever
`unavailable` says, unless that would break `minAvailable`.

For a reversible change to a Service with a fixed, positive replica count
(including `stable`, not `every`), the leader can watch the rollout instead
of a running [`nothing guard`](cli.md#guard-a-rollout):

```yaml
  rollout:
    minReady: 10s
    guard: {timeout: 5m, observe: 30s}
```

`guard` is off by default. `timeout` must exceed `minReady` plus `observe`
(default zero). Applying a changed spec after generation 1 starts the clock.
The leader saves the UID, generation, deadline and observation times in
`status.guard`. A new leader keeps the deadline. An expired heartbeat or
a ready node still waiting for its first heartbeat after an election breaks
the observation interval. Reapplying the same spec or changing labels
doesn't restart the clock.

All desired replicas must be current and ready after `minReady`, with no
extra copies, continuously for `observe`. A `ready` result ends the watch,
even if the Service fails later. At the deadline the leader rolls back only
if both the stored and freshly computed status show failure for that same
rollout, observed before the deadline and sustained for at least `observe`.
A short recovery, incomplete observation or missing preceding spec gives
`incomplete`, not a rollback. A concurrent Service write invalidates the
decision.

`rolledBack` restores just the preceding spec as a new generation. Neither
manual nor automatic rollback starts another watch, even if the restored
spec has a guard. Check its health separately. This doesn't undo migrations
or changes to Configs or Secrets. Upgrade all servers before opting in:
older leaders don't run the guard and can drop its fields. Either kind of
rollback pauses [Git sync](cli.md#git-sync) for the Service's `gitset`.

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
the floor to unblock it. Stable ordinals can't surge, so a floor equal to
`replicas` prevents replacing a ready ordinal. An obsolete ordinal that
isn't ready already counts against `unavailable`. A rollback can stop it
and restart it on the same node without waiting for it to become ready.

This doesn't prevent failures, lost nodes, deletion or explicit removal
of stable ordinals on scale-down. To scale below the floor, lower it in
the same spec. Upgrade all servers before relying on the budget.

### Placement

A Service can set `spec.priorityClass: high`, `normal` (the default) or
`low`. Each pass processes Services in that order, then by name within a
class, before Jobs. The first Service can claim room for all its pending
copies, including rollout surge. This doesn't reserve capacity or guarantee
progress: lower classes can wait indefinitely. A class change creates a
generation but doesn't change the instance template or evict running work.
The usual placement rules, budgets and rollout guards still apply. Upgrade
all servers before using classes. `nothing explain service NAME` shows an
explicit class.

A low-priority Service can opt in to [manual preemption](cli.md#manual-preemption)
with `spec.preemptible: true`. Set a positive `minAvailable`. Use only
stateless replicas: `every`, `stable`, `offline`, role probes, volumes
and `rollout.guard` are incompatible. Priority alone never requests a stop.

`spread: node` keeps replicas on different nodes. To keep them in different
failure domains, set `placement: {failureDomain: rack}`. Use any node label
key, for example `zone` or `powerFeed`. Each new replica needs a nonempty
value that no other replica of that Service uses, even during a surge.
Other Services can share the same rack. `prefer` can't override the rule.
A stopping replica holds its domain until the cluster records a terminal
status. Either form of the rule works with `spread: node`, but not with
`every: true` or `stable: true`. Stable ordinals stay pinned to their nodes
even when labels change. A Job needs all the labels but can reuse the
same rack on a retry.

Upgrade all servers before using `placement: {failureDomains: [rack, powerFeed]}`.
Use one to eight distinct label keys instead of `failureDomain`. Each key
must differ independently: a new rack on the same feed won't do. Placement
is greedy. It won't move earlier replicas to find a better combination.
`nothing explain` reports the first conflict in list order among occupied
values. Missing labels are checked first.

With three replicas and two racks, the third waits even if both racks have
idle nodes. Adding machines to a Pool in either rack won't help, so the
Pool doesn't grow for that replica. A Pool in a third rack can supply one
replica of that Service. With `failureDomain: name`, each new node has its
own domain. With multiple keys, a Pool must offer a free value for each.
Pools considered later in the same pass also skip values claimed by earlier
Pools for that Service. The leader [counts booting machines first](pools.md#shared-demand).

`status.message` and `nothing resilience` report missing labels and values
already in use. They use current node labels. Changing a label doesn't move
an existing replica.

To allow more replicas than racks, give the Service an explicit list of
racks and the largest allowed difference in replica counts. Upgrade all
servers first.

```yaml
placement:
  spread: node
  topology:
    - {key: rack, values: [east, west], maxSkew: 1}
```

With two copies in `east` and one in `west`, the fourth needs another
node in `west`. A missing or unlisted label won't do. A rack with no nodes
still counts as zero, even after a failure. Check `nothing resilience
--lose-domain rack=west` before choosing the limit: spare machines in
`east` alone might not restore the replica count.

Each new assignment must leave its own domain at most `maxSkew` above
the least populated listed value. This lets an underfilled domain catch
up. Count all wanted, unfinished copies of the Service, including surge
and pending starts, not copies asked to stop. During rollout the new
copies must also fit on their own, so old copies can't mask an imbalance.
Use one to eight rules with
distinct keys, separate from any `failureDomain` or `failureDomains` keys.
Each takes 2 to 32 distinct values in label-key syntax and a `maxSkew` of
1 to 10000. All rules must pass. Don't combine with `every`, `stable`,
`offline` or `rebalance`.

The limit applies to placement, not ongoing health. On scale-down and
rollout, among equally ready candidates the controller prefers to stop a
copy in fuller domains. Conflicting rules, drains, failures and label
changes can leave an uneven distribution. There's no automatic move to
repair it. `prefer` still ranks new assignments.

To keep new assignments off nodes under load, use [node pressure](#node-pressure).
Unlike the affinity preference below, `placement.avoid` is a requirement.

To run near a cache, give a Service or Job this preference:

```yaml
placement:
  affinity: {service: cache, mode: near}
```

`near` favors nodes with a `Service/cache` assignment. `avoid` favors
nodes without one. This is a preference, not a dependency or an isolation
guarantee. Pending assignments count, even from earlier in the same pass.
Stopping and finished instances don't. An absent target leaves all nodes
tied. Name a different Service, not a label or a Job. `every: true` has
no choice of node and doesn't accept `affinity`. Stable ordinals use it
only for their initial placement.

With affinity set, the scheduler filters nodes as usual, then ranks by
fewest siblings, matching `prefer`, meeting the affinity preference,
resource strategy, fewest instances and node name, in that order. A
change in the target's assignments doesn't trigger a move. Load balancing
won't move a matching replica to a nonmatching node just to even out
counts. A move to a preferred node can still take precedence. Use
`nothing explain` to see which nodes meet the preference now.

Set `placement: {strategy: balanced}` to pick the node with the lowest
projected utilization, or `strategy: binpack` for the highest. Both rank
nodes that fit after spreading replicas of the same Service and applying
`prefer` and `affinity`. Ties go to the node with fewer instances, then by node name.

For each resource the new instance reserves, divide the reservations on
that node, including the new instance, by its capacity. The highest fraction
across CPU, memory, disk and IOPS counts. A node missing a requested CPU or
memory total ranks behind nodes that report it. Without a strategy or reservations,
placement uses the usual instance counts. Limits and live usage don't affect
that ranking.

Placement by itself doesn't move running instances. A move to a preferred
node or a load rebalance starts an extra instance on the new node and
waits for it to be ready before stopping the old one.

When every replica of a service with `prefer` is ready and one runs off
the preferred nodes, and a preferred node that fits has been ready for 5
minutes, one moves there. That's at most once an hour unless a preferred node
came back since, so a service that likes a spot machine returns to it
after a preemption.

By default, the cluster rebalances by instance count, so services spread
out again after a lost node comes back or a new one joins. One of a service's
instances moves to a node with two fewer of that service's instances, or
one fewer and two fewer instances of services in all, that's been ready
for 5 minutes and is as preferred. That happens one move at a time across
the cluster, only while nothing else is changing. Services with
`volumes`, whose data stays where it is, or with `surge: 0`, which
can't run an extra one, never move this way. Load rebalancing skips
`every`, `stable` and Services with `failureDomain`, `failureDomains` or
`topology`. With `topology`, moves to preferred nodes are also off.

### Recovery nodes

Set `recoveryOnly: true` in an agent's config to hold that node for
replacements after node loss. Upgrade all servers first. Use a new node
or drain an existing one first, with no stable bindings, cached offline
work or maintenance in progress. Confirm `recovery-only` in `nothing get
nodes` before uncordoning it. Keep it outside autoscaling Pools.

- The leader tries ordinary nodes first, even ahead of a preferred reserve.
  All hard placement requirements still apply. The reserve needs a fresh
  heartbeat in the leader's term. Give replicas resource requests: the
  scheduler can only account for what they reserve.
- A replicated Service can use the reserve only for assignments of its
  current template lost while a reserve was registered, up to the number
  now missing. `status.recovering` counts replacements still waiting.
  The count survives elections. A placement on any node consumes one;
  changing the Service generation or recovering a cluster onto new
  machines clears the count.
- New work, scale-ups, rollout surges, voluntary moves and drains don't
  open the reserve. Jobs (including maintenance), `every` and `stable`
  never get new assignments there. A replacement can stay after its
  original node returns. To free the reserve, check general capacity
  and drain it, then uncordon it.
- This isn't fencing. As with ordinary replacements, a disconnected
  node might still be running the old copy. Never rely on a reserve to
  move a single writer safely.

### Rebalancing by reservation

Upgrade all servers first. Under `spec` on a stateless Service, set:

```yaml
placement: {strategy: balanced}
resources: {cpu: 600}
rebalance: {minGain: 10}
```

This replaces count-based load balancing for this Service. `minGain` is
1 to 100 percentage points. Compare the source's highest reserved fraction
with the higher of the two nodes' fractions after the move. For example,
moving 600 millicores between two 4-core nodes at 90% and 50% leaves them
at 75% and 65%. The gain is 15 points, so the move qualifies. Only the
resources the replica reserves count, not live usage. Both nodes must
report those capacities.

Use fixed replicas, a positive surge and at least one reservation. Don't
combine this with `every`, `stable`, `offline`, `volumes`, `roles`,
`failureDomain`, `failureDomains` or `topology`. The destination must have fewer
replicas, be as preferred,
meet placement requirements and have been ready for five minutes. The
controller skips previews, Git holds, canary pairs and unresolved rollout
guards. It starts one move on a quiet pass, not during maintenance or while
work waits for placement. It waits an hour between attempts per Service.

`status.movingFrom` and `status.moving` name the original and the extra.
The leader checks fresh heartbeats, fit and gain again before retiring the
original, respecting `minReady` and `minAvailable`. If the move no longer
qualifies or the extra isn't ready after five minutes plus `minReady`, it
cancels the extra once the originals are healthy. A spec change or replica
loss hands the Service back to ordinary reconciliation.

To require [node pressure](#node-pressure) as well as a reservation gain,
upgrade all servers first. An older leader can move the copy on gain alone.

```yaml
placement: {strategy: balanced, avoid: [cpuPressure, memoryPressure]}
resources: {cpu: 600}
rebalance: {minGain: 10, whenHigh: cpuPressure}
```

The source must report `cpuPressure` high and the destination must report
both conditions clear. The leader checks before starting the extra copy
and again before retiring the original. If the source clears or stops
reporting that condition, it cancels the surge once the originals are
healthy. These are samples, not proof of sustained load or of which
workload caused it. `whenHigh` applies only to reservation moves, not
moves to preferred nodes, drains or ordinary replacements.

Choose one condition in `placement.avoid` and reserve its resource:
`cpuPressure` needs `cpu`, `memoryPressure` needs `memory`, `ioPressure`
needs `iops` and `diskPressure` needs `disk`. Without `whenHigh`, source
pressure doesn't affect the decision.

### Node pressure

To keep new work off busy Linux nodes, first upgrade all servers. Older
leaders can ignore or discard the requirement. Configure thresholds in
`agent.yaml` on each eligible node and restart its supervisor:

```yaml
pressure: {cpu: 80, memory: 10, io: 20, disk: 90}
```

Each threshold is a whole percentage from 1 to 100. The agent samples
only the resources listed, at heartbeat time. At or above the threshold
it reports `high`, below it `clear`. An unavailable reading is `unknown`.

- `cpu`, `memory` and `io` use Linux `/proc/pressure` (`some`, `avg10`):
  the share of time over about ten seconds that at least one task stalled
  on that resource. This isn't CPU utilization or memory in use.
- `disk` measures the fraction of filesystem blocks unavailable to an
  unprivileged caller on the filesystem holding `dataDir`. It includes
  reserved blocks, not other mounts or inode exhaustion.

Check `nothing capacity`, then set this under `spec` on a replicated
Service or ordinary Job:

```yaml
placement:
  avoid: [memoryPressure, diskPressure]
```

List one or more distinct conditions: `cpuPressure`, `memoryPressure`,
`ioPressure`, `diskPressure`. Every listed condition must be `clear`.
Missing reports, including from older agents and scoped workers, don't
qualify. The leader waits for a heartbeat in its term and checks the Node
version and heartbeat age again before committing an assignment. A Pool
can't assume a new machine will be clear, so this work alone won't grow it.

This filters new assignments, including Job retries and move destinations.
It doesn't reserve capacity, cancel work or block restarts on an existing
assignment. Pressure can rise between samples. Changing `avoid` itself is
a template change and can roll a Service. Don't combine it with `stable`,
`every`, `offline` or maintenance.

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

A [fleet upgrade](cli.md#fleet-upgrades) is a standalone maintenance Job
with `maintenance.supervisorVersion` instead of an executable template.
It uses the same voter, inventory and window gates, but never schedules
an instance. Omit `dryRun` and `primaryService`. The required `deadline`
is for spec compatibility; the window bounds the whole upgrade. The
current target stays reserved against new Jobs during `restart` and
`settle`, even after cancellation until the window ends.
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

Pools don't count a reserved host as idle or remove it on a drain timeout.
Provider-selected shrink waits while the Pool has a maintenance reservation,
including during reboot recovery.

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

`resources` reserves capacity per instance, including its sidecars. Placement
checks the node's remaining offer and Pools use the same units for sizing.

```yaml
resources: {cpu: 250, memory: 128, disk: 2048, iops: 100}
```

`disk` (MiB) and `iops` (I/O operations per second) are optional node-wide
budgets. Upgrade all servers before using them: an older leader can ignore
or drop the fields. Set the totals in the agent config, for example
`disk: 32768` and `iops: 800`, leaving room for the OS and unreserved work.
Use whole numbers from 0 to 2147483647. Missing or zero offers can't satisfy
positive requests. Check `nothing capacity` before applying the workload.
The leader waits for a heartbeat in its term before using an offer.

These reservations don't allocate space, bind a volume, measure free space
or throttle I/O. Use [node pressure](#node-pressure) separately to check
current load. Stopping instances keep their claims until terminal. Reducing
an offer doesn't evict running work. Don't use storage reservations with
`stable`, `offline` or maintenance: those can restart or dispatch in place
without a fresh placement.

`cpu` is in millicores and `memory` in MiB. On a Linux node with cgroup v2
the supervisor also enforces these two resources:

| Field | On the node |
| --- | --- |
| `memory` | the most it may use, page cache included, with no swap: past it the kernel kills a process, and the instance says `out of memory, past its limit of N MiB` |
| `cpu` | its share of a busy node (`cpu.weight`, a tenth of the millicores); an idle node lets it use more |
| `limit.memory` | a cap above the reservation, for a run that bursts: it's placed by `memory` and killed past this |
| `limit.cpu` | a cap: throttled past it, idle node or not |

Use [`nothing recommend`](cli.md#size-a-service) to estimate CPU and memory
reservations for a Service from live or saved windows of cgroup readings.

An instance without `resources` has no cap. Every run of an instance,
sidecars too, shares its cgroup, and anything a run starts stays in it:
the agent gives each instance one under its node's (`/nothing/<node>/`,
the agent's `cgroup`) and each run one inside that. containerd's runs
take theirs through `ctr --cgroup`. A node whose kernel has no memory
controller (Raspberry Pi OS turns it off unless `cgroup_enable=memory`
is on the kernel's command line) holds instances to CPU alone; `nothing
get nodes` shows which under `LIMITS`. An agent that can't make the
cgroups (not root, cgroup v1) logs it and runs everything without limits
unless [requireEmptyCgroup](cluster.md#check-for-leftover-processes) is set.

On macOS the exec runtime has no limits. Apple's `container` runs each
container in a VM: it gets `limit.cpu` rounded up to whole CPUs and the
memory cap, no less than the 200 MiB the CLI takes, with its kernel in
it.
