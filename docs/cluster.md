# Run a cluster

Each node gets `/etc/nothing/agent.yaml`:

```yaml
name: node1
advertise: 10.0.0.11:4650
servers: [10.0.0.11:4650, 10.0.0.12:4650, 10.0.0.13:4650]
server: true
tokenFile: /etc/nothing/token
labels: {ssd: "true"}
volumes: {pgdata: /srv/pgdata}
ingress: {listen: ":8080"}
```

| Field | Meaning |
| --- | --- |
| `advertise` | host:port the others reach this agent on; a server's is its Raft ID |
| `servers` | every server's `advertise`, the same list everywhere |
| `server` | this agent is a server; leave false on client-only nodes |
| `token`, `tokenFile` | the cluster token (`nothing token` makes one) keys the secrets. On a [scoped worker](#scoped-workers), use its own token file instead |
| `autoscalers` | TLS servers only: [Service pins and replica limits](#service-autoscaling) |
| `gitRepositories` | TLS servers only: [Repository pins and approvals](#git-reconciliation) |
| `trialSoak` | optional [supervisor slot observation period](#observe-an-empty-node-before-acceptance) before accepting a candidate |
| `operatorRolesFile` | TLS servers only: [roles and live revocation](#operator-roles) for named grants |
| `namespaces` | TLS servers only: [Service ownership, quotas, isolation and delegation](#service-namespaces) |
| `stageSigner` | TLS servers only: require a [signed package statement](workflows.md#require-a-signed-package-statement) for staging |
| `workersFile` | TLS servers only: protected JSON map of static worker enrollments |
| `workerNetwork` | TLS servers only: [network enrollment](#network-enrollment) with a common placement template instead of `workersFile` |
| `workerKeysFile` | [expiring credentials](#expiring-worker-credentials) reread without a restart. Required with `workerNetwork`, optional with `workersFile` |
| `backupKeysFile` | TLS servers without `tls.plain`: private [checkpoint export grants](cli.md#scheduled-backups) with expiry and live rotation |
| `backupTokenSHA256` | same TLS requirement: one static checkpoint export digest instead of `backupKeysFile` |
| `ip` | where instances' ports are; the host of `advertise` when empty |
| `bind` | `:4650` |
| `dataDir` | `/var/lib/nothing`: Raft's log and snapshots, instance directories |
| `labels` | what placement selects on |
| `volumes` | host volumes: name to path |
| `cpu`, `memory` | millicores and MiB to offer; zero detects logical CPUs and host RAM on Linux and macOS at startup. Unknown RAM remains unbounded. Set explicit offers for constrained hosts. |
| `capacityCeilings` | Optional server map, e.g. `{node1: {cpu: 3000, memory: 6144}}`. Cap each unscoped node's offer on heartbeat, including unknown offers from older supervisors. Configure identically on every server. Scoped workers always use their enrollment instead. |
| `disk`, `iops` | optional [storage offers](objects.md#resources) in MiB and operations per second. Default 0 for both, never auto-detected. |
| `recoveryOnly` | reserve the whole node for [lost Service replicas](objects.md#recovery-nodes). Default `false`. Not available on scoped workers. |
| `pressure` | optional Linux thresholds for [new assignments](objects.md#node-pressure), e.g. `{cpu: 80, memory: 10, io: 20, disk: 90}`. Omit a resource to skip sampling it. |
| `cgroup` | where instances' cgroups go on Linux, under `/sys/fs/cgroup`: `/nothing` (a cgroup for the node in it, one per instance in that), `off` for none and no limits ([objects.md](objects.md#resources)) |
| `requireEmptyCgroup` | Linux only, default `false`: [check the node's cgroup](#check-for-leftover-processes) before starting work or exiting for an idle upgrade |
| `reportSecretVersions` | default `false`: report Secret names and object versions used at task launch in [Instance status](api.md#task-launch-versions) for [rotation checks](web.md#check-secret-rotation) |
| `runtimes` | limit to some of `exec`, `containerd`, `container`; every one found when empty |
| `containerd` | `ctr` (found on `PATH`), `namespace` (`k8s.io`, where zgap imports images) |
| `container` | `cli`: Apple's `container`, found on `PATH`; needs `container system start`, and is added when it answers if that comes after the agent starts. `user`: for an agent run as root (a launchd daemon), the user whose login session runs the container services; the CLI runs as them through `launchctl asuser` and `sudo`, and they get the instance directories |
| `dns` | `listen` (`127.0.0.1:5354`, `off` for none), `domain` (`nothing`), optional [`singleRoles`](network.md#single-holder-roles) for names like `primary.pg`, `requireFresh: true` for a 15s leader watch limit and zero TTL across the zone |
| `ingress` | `listen`, optional [`tls`](network.md#https-ingress) for HTTPS or `h2c: true` for [cleartext HTTP/2 and gRPC](network.md#route-grpc); no ingress when absent |
| `tcpRoutes` | optional [loopback TCP listeners](network.md#local-tcp-routes) for named Service ports, with optional disconnect on role loss; independent of `ingress`, not on scoped workers |
| `tls` | `ca`, `cert`, `key`: the API and the etcd gateway are served in TLS, and agents reach each other over HTTPS, trusting that CA only. Optional [`renew`](tls.md#scheduled-renewal) for the node certificate |
| `etcd` | servers only: `listen` (`:2379`) serves etcd's v3 API, `users` names a Secret of user: password |
| `tuning` | `heartbeatTTL` (30s), `gcAge` (15m), `nodeGC` (24h), `serverGC` (off, remove silent servers down to three), [`raftEvents` and `decisionEvents`](#servers), [audit](api.md#mutation-audit) (all off) |
| `gc` | `every` (1h), `images` (72h), `files` (24h), each a duration or `off`: what runs here left and no longer use goes ([below](#gc)) |

Ship it with zgap, once per node (`deploy/zgap.yaml` lists the vars),
from a release's package or one `make package` built:

```sh
zgap deploy nothing-0.2.0-linux-arm64.zgap --sudo --target admin@10.0.0.11 \
  --set NAME=node1 --set ADVERTISE=10.0.0.11:4650 --set SERVER=true \
  --set 'SERVERS=["10.0.0.11:4650","10.0.0.12:4650","10.0.0.13:4650"]' \
  --set TOKEN="$(cat token)"
```

The Linux package runs two parts of `nothing agent`. `nothing.service`
(`-part control`) owns Raft, the API and etcd. It authenticates and forwards
logs, top and GC to `nothing-supervisor.service` (`-part supervisor`) over a
private Unix socket. The supervisor owns the runs, heartbeats, DNS and
ingress. Deploy restarts control and starts the supervisor only if stopped.
After the first conversion, a control restart or crash leaves runs and probes
in place. API and etcd connections still have to reconnect.

`get nodes` keeps the control version in `VERSION` (`supervisor-only` when
its version file is missing or empty). `SUPERVISOR` shows the version
running the workloads. A standalone agent reports the same version in both.
On Linux, `INSTALLED` shows the version at the agent's executable path if
it still matches the running supervisor or control binary. The agent never
runs a replacement to check its version. `-` means unknown, including on
older nodes that don't report these fields. In JSON the status fields are
`version`, `supervisorVersion` and `installedVersion`.

By default, changing supervisor code or settings (including credentials,
labels and runtimes) needs `systemctl restart nothing-supervisor` or a reboot. Drain
first when needed and do this one host at a time. To take a host out, stop
both units and, if configured, the [socket unit](#keep-dns-and-ingress-sockets-open).
Don't run another agent against the same data. Standalone `nothing agent`
still runs both parts in one process. A supervisor stop
withdraws readiness, then stops its runs; a supervisor crash can require
cleanup and relaunch. [Rescue](#survive-one-supervisor-crash) can keep one
known child through a fatal signal. It never adopts arbitrary orphans.

On boot the first watch asks the leader. If it fails or takes over four
seconds, only [offline services](objects.md#offline-services) can start
from local state. The first full view reconciles by UID and generation.

## Check for leftover processes

On Linux, set `requireEmptyCgroup: true` in `agent.yaml` to require a
working cgroup v2 setup. Don't combine it with `cgroup: off`. Upgrade
both parts before adding the key: older versions reject unknown fields.

Except during a [trial](#try-a-supervisor-once), [handoff](#hand-off-running-services)
or [rescue](#survive-one-supervisor-crash), the supervisor still tries to
stop leftover runs on startup. After that
sweep it requires `populated 0` in the node's `cgroup.events` before the
first heartbeat, assignment watch or offline start. If the subtree is
still populated or the check fails, the supervisor exits with an error.
The split control process can keep running. Check the supervisor log and
`/sys/fs/cgroup/nothing/<node>/cgroup.events` (adjust for `cgroup`) before
retrying. A persistent failure can trigger systemd's start limit.

An [idle upgrade](#upgrade-an-idle-supervisor) checks the same file before
and after asking the leader. It never kills processes to make the node
idle. A failed check defers the upgrade until a later watch.

Keep the node name and cgroup path stable. This checks only that subtree
at the time of the read, not other paths, runtimes or hosts. It doesn't
fence another supervisor or adopt a running workload.

## Upgrade an idle supervisor

On Linux, to let an idle supervisor pick up the next installed version,
use a systemd drop-in for `nothing-supervisor.service`:

```ini
[Service]
Environment=NOTHING_UPGRADE_IDLE=1
```

The setting takes effect on the next supervisor start, not on a daemon
reload alone. Keep the package's `Restart=always`. Both the running
supervisor and the new control process must support the check. Deploy as
usual. Starting 30 seconds after startup, the supervisor checks after
successful watches, at most once every 30 seconds. It exits for systemd
to restart only when:

- The installed executable matches the live control process and has a
  different version from the running supervisor. This includes downgrades.
- No local run or status report is outstanding and no offline plan could
  start work on reboot.
- The leader confirms with a quorum that the node is ready, isn't draining
  or reserved for maintenance and has no unfinished or lost assignments.
- No ingress request (including streaming gRPC), local TCP session or
  pending TCP dial is active. The supervisor checks before asking the
  leader and again just before exit. If traffic is still active, it keeps
  serving and retries on a later watch. The running supervisor must already
  support this check. Staging a new binary alone doesn't add it.

This never drains the node or adopts running processes. An `every`
Service or continuous traffic can defer the restart indefinitely. After
passing the final check, the old supervisor stops forwarding new traffic:
requests can get HTTP 503 and new TCP connections can close. DNS and idle
HTTP connections don't block the restart. Later assignments wait for the
new supervisor. Allow for interruptions while it starts. A settings-only
change still needs a manual restart.

See [`nothing upgrade status`](cli.md#upgrade-status) for the versions and
last reported wait on each node. Use `nothing upgrade status -target VERSION`
to require an exact match and a fresh heartbeat. The optional Node status
field `idleUpgrade` comes from the supervisor, not the control process.

## Upgrade idle supervisors in sequence

For planned upgrades set `Environment=NOTHING_UPGRADE_IDLE=fleet` instead
of `1` on each split supervisor **before** staging a release. Restart the
units to pick up the setting when safe. Upgrade all servers to understand
fleet Jobs first. Use authenticated TLS. Check that each running supervisor
reports `fleetOnly: true`; a supervisor still using `1` can exit on its own.
Stage the binaries and upgrade the control processes separately. Then
[preview and start a fleet Job](cli.md#fleet-upgrades).

The same local idle checks apply. The server permits only the Job's current
target to exit, not every idle machine at once. A node running an `every`
Service can hold up the entire Job. Nothing drains it or stops playback.
A Service assigned after the check waits for the supervisor's next watch.
As with `1`, allow for DNS and ingress interruptions. This mode doesn't use
supervisor slots, download binaries or roll back a bad installation. If a
node fails to come back, fix that node before the window closes or start a
new Job after recovery.

## Hand off running Services

On a dedicated Linux split node, `-handoff web,api` lets the supervisor
replace itself while keeping the running instances of `web` and `api`.
List up to 32 distinct Service names, separated by commas without spaces.
`-handoff web` also covers multiple replicas. The node must have 1 to 32
live instances, all eligible. The supervisor stays the parent of each
foreground process or attached `ctr` client, with the same PID and log pipe.
For one automatic takeover during the upgrade, start with
[`-fallback`](#keep-the-previous-supervisor-through-handoff). Try it on a
disposable node first.

Set up the node **before** placing the Services. Use a root supervisor,
cluster TLS without `plain` and the full node credential. Set
`requireEmptyCgroup: true` and `runtimes: [exec]`. Omit `tcpRoutes`.
Don't enable idle upgrades or slots. The package defaults don't qualify.
Set `dns: {listen: "off"}` and omit `ingress`, or use
[systemd socket activation](#keep-dns-and-ingress-sockets-open) for all
configured DNS and ingress listeners. Use a `nothing-supervisor.service`
drop-in:

```ini
[Service]
ExecStart=
ExecStart=/usr/local/bin/nothing agent -part supervisor -config /etc/nothing/agent.yaml -handoff web,api
```

Reload systemd and start the supervisor on the empty node. This mode
uses leader watches even after startup. Run one foreground `exec` process
per instance with an explicit non-root `user` and non-root primary group. It
must start directly in its cgroup v2 leaf (`clone3`); there's no fallback
to moving it later. The supervisor owns `.logs` (0700), signals the main
process and cleans up the leaf after exit. Use a fresh instance, not a
work directory with logs owned by the workload.

For foreground containers, use `runtimes: [containerd]` or
`runtimes: [exec, containerd]` for a mix. Set
`containerd: {ctr: /usr/bin/ctr, namespace: web-only}`. Use an absolute
path and a private namespace (a DNS label other than `default`, not
`k8s.io`). Keep the containerd daemon, address and `ctr` unchanged across
the upgrade. Reserve the node and namespace for the listed Services. Set
`runtime: containerd`, a digest-pinned `image` (`@sha256:`) and a numeric
non-root `user` such as `1001:1001`. The supervisor starts `ctr run --rm`
with a fresh ID. Both supervisors must see exactly the expected containers
and one running task per container. They check the image, instance label, cgroup, task PID and
start times of both task and client. Signals go through `ctr` to that ID.
Record both PIDs before upgrading and compare them afterward.

Use only always-restarting Services without sidecars, fetches,
files, volumes, roles, workspace, deadline, preview, offline start or
partition policy. Don't use `${...}` references, even for ports. The
process can read `PORT_<NAME>` from its environment. Other unfinished
assignments prevent a handoff. The flag doesn't reserve the node or block
scheduling.

1. `nothing node cordon NODE` (don't drain). Wait for all instances
   to be ready, no other unfinished or lost assignments, no offline plan
   and no pending reports. Record each PID, start time and restart count.
2. Atomically replace the installed binary with a verified build of a
   different version that supports handoff. Restart only `nothing.service`.
   Keep the config, credentials, CA, user, data and cgroup paths unchanged.
   Check control and installed versions with `nothing upgrade status`.
   Confirm `IDLE UPGRADE` says `handoff` and check the running unit's
   `-handoff` argument against the Service names. Multiple instances, a
   list of names or mixed runtimes require both builds to support sets.
3. Once control is healthy, run
   `systemctl kill --kill-whom=main --signal=SIGUSR2 nothing-supervisor.service`
   once on the node. Don't send the signal to an ordinary supervisor or
   repeat it during startup. Never supply `-inherit` yourself.
4. Check `journalctl -u nothing-supervisor` for `supervisor handoff: resumed`,
   the supervisor version and each child's PID, logs, readiness and restart count.
   Check DNS and a real Route if configured. Only then run
   `nothing node uncordon NODE`.

Both images ask the leader for a full view and check the cordon, node
identity and complete cgroup tree, including a single PID per task leaf.
The replacement checks every assignment, task and log directory before
resuming any runner. Each image has a five-second context for the set. These checks don't lock
the cluster. Keep other changes off the node. Callbacks, probes and log
copying pause during exec; a full pipe can block the child. Probe counters,
grace periods and restart backoff start over.

With socket activation both builds must support handing off listeners.
The old supervisor checks the new control's capability before exec. The
replacement checks the inherited sockets against the config again. It
starts serving after adopting the children and getting a fresh routing watch.
The ports stay bound, but accepted connections close, in-flight requests
can be lost and the new ingress starts with fresh counters and health checks.

A refusal before exec leaves the old supervisor in charge. Without
`-fallback` there's no automatic rollback after exec. A changed assignment,
child exit or lost leader can make the new supervisor exit before it
reports or sweeps. The child may survive outside the systemd unit or
lose its output reader.
`Restart=always` then starts a cold supervisor. With `-handoff` it won't
kill or adopt surviving processes. It checks for `populated 0` in the
node's `cgroup.events` before and after removing empty cgroup directories.
A failed check or removal stops startup before the first heartbeat. This
can leave a node unavailable until an operator resolves the leftovers.
Starting without `-handoff` restores the usual startup sweep. Older
handoff builds can also kill leftovers on restart. Check the installed
binary before relying on these safeguards.

In containerd handoff mode the supervisor also checks the private namespace
before cold startup and each fresh launch. On cold startup `ctr containers ls -q`
must list nothing and `ctr tasks ls` must print only the `TASK PID STATUS`
header. Later launches allow only running tasks the supervisor owns. Both
commands share a five-second timeout. A failed check or even a stopped
task without a container blocks startup or launch. These checks don't
lock the namespace or fence processes that `ctr` can't see. Neither path
adopts or signals an unknown task by name.

Keep the node cordoned on failure. Check the journal,
`ctr -n web-only tasks ls`, containers and cgroup before intervening.
Don't start a second copy or assume the old process is fenced.

## Keep the previous supervisor through handoff

Add `-fallback` to the `-handoff web,api` drop-in **before** starting
on an empty node. Both builds must support it. Keep `KillMode=mixed`,
start control first from the same binary and use a Linux kernel with
procfs, `pidfd_open` and `waitid(P_PIDFD)`. Disable DNS, ingress and
socket activation. For containerd use a native `ctr`, not a wrapper.
Don't combine this with `-rescue` or supply `-fallback-child` yourself.

Follow the same cordon, install and `SIGUSR2` steps. The systemd main
process stays on the previous binary. It forwards the signal to the inner
supervisor and keeps the callback listener, lock, log readers and kernel
handles for the entire set. Check for `supervisor fallback: armed` and a
`supervisor handoff: resumed` line per instance. Leave the node cordoned
while checking the new supervisor. Uncordon to accept it. Wait for
`supervisor fallback: disarmed` before another maintenance window.

If the inner supervisor dies by signal or exits nonzero during handoff or
after resuming, the previous binary attempts one takeover. It requires
unchanged config, installed candidate and live control, the same surviving
children and a fresh leader watch at least as new as the candidate's last
reconciled view. The node must still be ready and cordoned, not draining.
Every assignment must pass the handoff checks again. A changed or missing
child, an extra survivor or lost quorum can prevent fallback. A clean stop,
a hang, loss of the main process or a reboot isn't covered.

After `supervisor takeover: checking`, verify every resumed PID, readiness,
logs and restart count. `nothing upgrade status` should show the previous
supervisor and the new control and installed versions. Fallback doesn't
rewrite the installation or roll back control. Keep the node cordoned
until you've resolved the failure. After either outcome, drain and restart
on an empty node to arm another handoff.

## Survive one supervisor crash

`-rescue web` protects one `exec` or containerd Service if a fatal signal
such as `SIGKILL` takes out the inner supervisor. The systemd main process
stays alive as a Linux subreaper. It holds the private callback listener
and the supervisor directory lock. When the inner supervisor dies, the
kernel makes the main process the parent of the foreground command or
attached `ctr run --rm` client. It can then supervise the same PID, read
the same log pipe and collect the exit status itself.

Start on an empty, dedicated Linux node. Follow the [handoff requirements](#hand-off-running-services)
for either `runtimes: [exec]` or `runtimes: [containerd]`, including
full TLS credentials and `requireEmptyCgroup: true`. Use
`dns: {listen: "off"}`, no ingress, no TCP routes and no socket activation.
Use a kernel with `pidfd_open`, `waitid(P_PIDFD)` and procfs. Keep the
package's `KillMode=mixed`. Start control first from the same installed
binary. Use this supervisor drop-in instead of handoff, slots or idle upgrades:

```ini
[Service]
ExecStart=
ExecStart=/usr/local/bin/nothing agent -part supervisor -config /etc/nothing/agent.yaml -rescue web
```

Place the one Service, then `nothing node cordon NODE` and leave it
cordoned, not drained. Check `journalctl -u nothing-supervisor` for
`rescue: checkpoint for web pid` and compare the PID with the running
process. The supervisor tries to checkpoint at most once per five seconds
on full leader watches. It needs one ready instance, no other live or lost
assignments, no pending reports and only the task PID in the node's cgroup.
An offline plan blocks startup. Never set `-rescue-child` yourself.

Check `nothing upgrade status` with the cluster token for the last rescue
report. `waiting` precedes the first attempt. `sent` means the supervisor
sent a checkpoint to the socket less than 30 seconds before the heartbeat.
It isn't an acknowledgement from the parent. A failed attempt or 30 seconds
without another send changes the report to `deferred`. Check the journal
for the reason. `consumed` means the parent took over and can't do it again.
These reports can lag during a partition. They don't authorize a restart.

For containerd the logged PID is the client, not the task. The shim keeps
parenting the task. Use a native `ctr` binary, not a wrapper. The parent
compares `/proc/PID/exe` with the configured `ctr` before takeover. It
checks both start times and the sole running task in the private namespace.
A changed client or task, or even another surviving child such as a `ctr`
inspection command, can block takeover. Don't replace `ctr` while armed.

The checkpoint lives only in the parent. It includes a kernel handle to
the process and a duplicate pipe reader, not a saved PID file. Before
reconciling a newer view the supervisor sends the parent the minimum
index to require on takeover. The parent checks the installed and control
binaries, config, CA and child identity. It then requires a fresh leader
view with the same node UID and unchanged assignment and repeats the
handoff checks before heartbeating. A checkpoint message doesn't guarantee
those checks will pass. Deploying a different binary disables takeover.

After `supervisor handoff: resumed`, check PID, logs, readiness and restart
count. There's no second takeover. Schedule a drained restart to rearm it.
A normal stop forwards `SIGTERM` and stops workloads. An exit by code,
loss of the main process, a host restart or a failed check doesn't trigger
adoption. As with handoff, a cold restart won't sweep surviving processes.
Keep the node cordoned and inspect the journal and cgroup before cleanup.
Don't remove the flag to force a restart. This isn't fencing. A full pipe
can block the child, buffered log bytes can be lost and a last reader
closing can cause `SIGPIPE`. Test on a disposable node first.

## Try a supervisor once

On a Linux split node you can keep a known-good supervisor and give a
replacement one startup attempt. If it exits before acceptance, systemd
starts the previous binary. This is an alternative to `NOTHING_UPGRADE_IDLE`,
not an automatic restart. It doesn't protect running workloads. Cordon the
node, drain it if necessary and verify it has no unfinished or lost
assignments, including `every` Services, **before** restarting. A normal
stop ends runs and a fallback does the usual startup sweep.

Use cluster TLS without `plain`, the full node credential and
`requireEmptyCgroup: true`. Keep the same config, node identity, cgroup,
data and runtime paths across both versions. Verify both builds and keep
a separate trusted copy of `nothing` as the launcher. The launcher and
candidate must support slots. Upgrade every server to support the
[trial check](api.md) before trying a new supervisor. An older
server can reject the check, leaving the old slot in place. Neither the
control service nor zgap manages these files.

1. As the service user, make a persistent `0700` directory on an executable
   local filesystem with trusted parents, separate from the agent data and
   runtime directories. Only the operator and the unit may write there.
   Copy the known-good binary into it as a regular file named by its
   lowercase SHA-256 digest, mode `0500`. Write that digest alone to
   `current` (regular file, mode `0600`, optional final newline). The
   digest checks the copy, not its provenance. Never edit a binary in place.
2. Keep `Restart=always`, unset `NOTHING_UPGRADE_IDLE` and override the
   supervisor unit's command. For example, with the launcher installed at
   `/usr/local/libexec/nothing-launcher`:

   ```ini
   [Service]
   ExecStart=
   ExecStart=/usr/local/libexec/nothing-launcher agent -part supervisor -slots /var/lib/nothing-slots -config /etc/nothing/agent.yaml
   ```

   Reload systemd and verify a start from `current` first. The launcher
   uses `exec` so the PID and any systemd listeners stay with the process.
3. To try a candidate, install it the same way under its own digest. Write
   a fresh marker like `current` and rename it to `next` in that directory.
   Any subsequent start, including a reboot, consumes it. Restart the unit
   once. Use one unit and one operator. Don't stage another trial or change
   any slot files during startup. Never invoke the internal `-trial` flag.

The launcher checks `current`, renames `next` to `attempt` and syncs the
folder before checking and executing the candidate. Without `next` it
always runs `current`, even if `attempt` remains. A missing or invalid
`current` stops startup. Check permissions, free space and systemd start
limits if the unit won't restart.

After listener setup, the candidate checks for an empty cgroup and no
saved offline work. It requests a full leader watch and checks the cordon,
address, previous runtimes and assignments. Then it asks the leader to
confirm with a fresh quorum that the same Node revision is still cordoned
and has no unfinished or lost assignments. Both requests share a 15s
budget, with 5s per server per request. Loss of quorum fails the trial.
This check doesn't reserve the node. Keep it cordoned through verification.

The candidate rechecks the cgroup and offline plan. It doesn't sweep, heartbeat,
replay an offline plan or reconcile the probe before acceptance. On success
it rechecks the running image, renames `attempt` to `current`, syncs the
folder and starts normal operation. Its first full watch must be at least
as recent as the quorum check. The rename is the acceptance point. By
default a hung candidate can block startup indefinitely.

### Bound a trial's startup checks

For systemd 246 or newer, you can replace the override in step 2 with:

```ini
[Service]
Type=notify
NotifyAccess=main
TimeoutStartSec=90s
TimeoutStartFailureMode=kill
ExecStart=
ExecStart=/usr/local/libexec/nothing-launcher agent -part supervisor -slots /var/lib/nothing-slots -slot-notify -config /etc/nothing/agent.yaml
```

Keep `Restart=always` and `KillMode=mixed`. Test the override on the empty
node before staging anything. Both the launcher and candidate need
`-slot-notify`. Don't set `NOTIFY_SOCKET` yourself. The timer starts with
the unit, so allow time for hashing both binaries, runtime and listener
setup, and the leader check. If the candidate hangs during those checks,
systemd kills it. The next start runs `current` because the launcher already
consumed `next`.

The candidate sends `READY=1` after the checks and immediately before the
rename. A send error leaves `current` alone. For a normal start or fallback,
the launcher sends it after validating `current` and before `exec`, so the
known-good binary doesn't need notification support. In either case this
ends the startup timer, not a health check on the running workloads. A
stuck filesystem, a failure after notification or an incompatible config
can still require manual intervention.

### Observe an empty node before acceptance

With the `Type=notify` override above, set `trialSoak: 10s` in `agent.yaml`
to repeat the checks before `READY=1` and promotion. Use a positive duration.
Omit the key for the usual single check. Only a trial waits. A trial with
`trialSoak` but without `-slot-notify` fails.

Upgrade control and the known-good `current` to versions that understand
`trialSoak` before adding the key. Verify an ordinary start with the new
config before staging `next`. Older candidates reject the unknown key and
fall back, but an older `current` would reject it too.

The window starts after the first successful check. The candidate waits up
to 5s between checks and starts a final check at or after the end of the
window. Each round gets a fresh full watch and quorum confirmation with
its own 15s request budget. The Node UID and revision must stay the same,
the watch must not go backwards and the node must still be cordoned and
empty. A failed check or cancellation stops the trial without promotion.
Allow for the window and probe time in `TimeoutStartSec`. The candidate
doesn't extend the timer or send heartbeats while waiting. Keep the window
short enough for the node's heartbeat timeout. These checks sample idle
startup, not running workloads. There is no automatic rollback after the
rename.

### Verify the result

Check `journalctl -u nothing-supervisor`, `current`, `nothing upgrade status`
and node health before uncordoning. A leftover `attempt` is not a retry
request. Keep the old binary for a manual rollback. To switch back after
acceptance, stop the supervisor and any socket unit on the emptied node,
replace `current` atomically with the old digest, ensure there's no `next`
and start the units again.

## Keep DNS and ingress sockets open

On Linux, systemd can hold the listening sockets across supervisor
restarts. New connections and datagrams queue until the replacement has
its first full watch and has updated DNS and ingress. Starting offline
workloads doesn't open the queues. Without a leader, requests can time
out. Queues are finite and accepted connections don't transfer. This
neither preserves workloads nor makes a restart interruption-free.

For [local TCP routes](network.md#local-tcp-routes), either leave all
`tcpRoutes` out of the socket unit (the supervisor binds them as before)
or add one `ListenStream=` per route, for example
`ListenStream=127.0.0.1:15432`. Match each loopback address and port
exactly. The supervisor starts accepting on those sockets only after a
fresh leader watch has updated the endpoints. A watch with no ready
backend still counts. Pending dials and active sessions still block
[idle upgrades](#upgrade-an-idle-supervisor). Neither planned handoff nor
rescue supports `tcpRoutes`, even with socket activation.

For `dns.listen: 127.0.0.1:5354` and `ingress.listen: ":8080"`, create
`/etc/systemd/system/nothing-supervisor.socket`:

```ini
[Socket]
ListenDatagram=127.0.0.1:5354
ListenStream=127.0.0.1:5354
ListenStream=[::]:8080
BindIPv6Only=both
Accept=no
Service=nothing-supervisor.service
```

On an IPv4-only host use `ListenStream=0.0.0.0:8080` and omit
`BindIPv6Only`. Match the configured ports and addresses. Use canonical
IP literals or `:port` for a wildcard. Omit both DNS sockets if DNS is
off, or the ingress socket if ingress is absent. The unit can contain
just TCP routes if DNS and ingress are both off. Missing, duplicate,
extra or mismatched sockets fail startup. Don't enable this on scoped
workers.

Create `/etc/systemd/system/nothing-supervisor.service.d/sockets.conf`:

```ini
[Unit]
Requires=nothing-supervisor.socket
After=nothing-supervisor.socket

[Service]
Environment=NOTHING_SUPERVISOR_SOCKETS=1
```

Keep the packaged service enabled. It starts the socket, so don't enable
the socket separately. For the first conversion, install a supporting
binary, drain if needed and switch one host at a time. The old supervisor
must release the ports before systemd can bind them:

```sh
systemctl stop nothing-supervisor.service
systemctl daemon-reload
systemctl start nothing-supervisor.service
systemctl status nothing-supervisor.socket nothing-supervisor.service
```

Check the listeners you configured against real backends. For later
upgrades restart only the service, or on eligible nodes without TCP
routes use the signal above for a [planned handoff](#hand-off-running-services).
Stopping just the service leaves traffic able to start it again. For
maintenance, stop both with `systemctl stop nothing-supervisor.socket
nothing-supervisor.service`. Stop both before changing the socket unit
or reverting to an older binary. For a binary that only supports DNS
and ingress sockets, remove the TCP route `ListenStream=` lines. If
that leaves no sockets, or to turn off activation entirely, remove both
files above. Reload systemd and start the service again.

## Partitions

By default the supervisor keeps existing runs going during a partition.
After 30s without heartbeats (the default TTL), the cluster can replace
movable instances. [Service partitions](objects.md#service-partitions)
let you set a separate local stop timer with `partition.stopAfter`.

The supervisor watches the servers itself. Only a fresh full watch from
the leader confirming the assignment starts or renews the timer. Cached
state, follower reads, heartbeats and callbacks don't count. A local
control restart doesn't stop the Service if the supervisor can still
reach the leader. Upgrade the supervisors as well as the servers before
relying on this policy.

This is a local stop, not hard fencing. The cluster doesn't wait for the
old process to exit before starting a replacement. Shutdown takes time,
a stalled supervisor may not act, and a disconnected node can't report
its loss of readiness. For a single writer, enforce exclusion at the
resource, for example with fencing tokens.

## GC

Every `gc.every` each agent removes what runs here left behind:

- images it pulled itself that no run here has used for `gc.images`.
  Images it found there already (imported by zgap, on a node with no
  registry, say) are never its to remove. The ones it pulled are listed
  in `dataDir/images.json`. With containerd the `sha256:` ref its CRI
  plugin keeps beside an image goes too, or the content would stay.
- the files of instances that succeeded, failed or were stopped
  `gc.files` ago: downloads, rendered files, env files. Their logs stay
  for `nothing logs` until the instance is deleted.
- a workflow run's workspace once every job here that names it has
  finished `gc.files` ago.

A run that wants a removed image pulls it again. `nothing node gc NODE`
runs a pass now (`-dry` lists what would go, `-older 0s` takes
everything unused).

Before starting an instance, the agent checks downloads pinned by `sha256`,
including each file unpacked from an archive. It fetches missing or damaged
files from the original URL and retries until the checksum matches. Older
archives without a list of unpacked files need one fresh download.

## Service autoscaling

[`autoscalers`](cli.md#leader-autoscaling) pins Service names, UIDs and
replica ceilings on TLS servers. Start in preview on every server. The
leader follows the replicated Service policy until it loses leadership.

## Git reconciliation

Set [`gitRepositories`](cli.md#agent-reconciliation) on TLS servers to run
pinned Git previews or repairs on the ready leader. Applying a Repository
alone doesn't grant fetch or write access.

## Operator roles

To restrict or revoke [named observers](api.md#named-observers) and
[named promoters](api.md#named-promoters), put the same private file on
every server and set `operatorRolesFile: /etc/nothing/operators` in
each server's config. Requires TLS without `plain` and a cluster token.
Restart each server once. Without this setting, servers still accept
signed observer and promoter grants without checking roles, but reject
[namespace administrators](cli.md#administer-one-namespace) and
[push grants](workflows.md#push-grants). The file
isn't in Raft or backups. Install it before joining or recovering a server.

```text
role watch read/status read/events read/upgrade/status read/rotation/db
role deploy read/canary/web promote/web rollback/service/web rollback/route/web deploy/blue/web
role build run/build stage
role hook push/build
role resize scale/blue/web
role maintain admin/blue
bind ops maintain 2026-01-01T00:00:00Z
bind on-call watch 2026-01-01T00:00:00Z
bind release deploy 2026-01-01T00:00:00Z
bind ci build 2026-01-01T00:00:00Z
bind git-app hook 2026-01-01T00:00:00Z
bind oncall resize 2026-01-01T00:00:00Z
```

A role is a limit, not a credential. For example, `release` still needs
an observer token for a specific canary revision and a separate promoter
token for each reviewed step. `read/rotation/db` requires an observer token
for [one version](cli.md#check-secret-rotation) of Secret/db. It doesn't
allow reading the object. `admin/blue` requires a separate signed
grant for `blue`, a configured namespace and `tuning.audit: true`.
It permits repeated reads and applies. Without [isolation](#isolated-namespaces),
that includes arbitrary host code with access to Secrets. Trust those
administrators like cluster operators. No role
opens the web console. The cluster token, legacy run and scrape tokens,
workers and backups keep their separate permissions.

- `role NAME PERMISSION ...` lists distinct permissions. The example uses
  all forms except `read/metrics`, `read/targets` and `preview/APP`.
  `preview/APP` needs audit and a [hook grant](workflows.md#github-pull-request-hook)
  for an exact plan. It records `push/ACTOR` like a Workflow hook. Use literal object
  names, not patterns. `scale/NAMESPACE/SERVICE` and `deploy/NAMESPACE/SERVICE`
  also require the corresponding namespace binding. `stage` covers any
  independently signed staging plan, but each token still authorizes just
  one exact request. `push/WORKFLOW` requires auditing and a separate
  grant pinned to the Workflow UID and generation. It permits repeated
  starts with a Git ID, not the default-only checked start of `run/WORKFLOW`.
- `bind ACTOR ROLE SINCE` assigns one role per actor. Role and actor names
  are lower-case DNS labels up to 63 characters. Only tokens issued at or
  after `SINCE` (UTC, whole seconds) work. To revoke all grants for an
  actor, remove the binding. When reusing a name or expanding its role,
  set the cutoff after the last old token's issue second and mint
  fresh tokens. Otherwise old unexpired grants can work again.
- `serviceAccount sa-NAME ROLE SINCE` binds a [service account](cli.md#service-accounts)
  instead of an operator. With any such binding, `sa-` is reserved on this
  server. Rename any existing `sa-` operators before enabling it. Use only
  `read/status`, `read/metrics` and `read/targets` in a monitoring role, or
  a single `deploy/NAMESPACE/SERVICE` in a deployment role. Never mix them.
- `revoke DIGEST` blocks one token. Use the lowercase SHA-256 of the exact
  bearer token without `Bearer ` or a trailing newline. Keep the digest
  until expiry. Identical grants minted in the same second can be the
  same token. Never put bearer tokens in this file.

Use a regular file up to 1 MiB, mode `0600` in a private directory. An
empty file denies all named grants. Missing, unreadable or invalid files
prevent startup and deny named access at runtime. Replace the file by
atomic rename on each server. Check [permissions](cli.md#check-permissions)
on each one. A follower and leader can disagree during distribution.
Servers read the file on each named request. The leader reads it again
before proposing a write. A change observed before append invalidates a
queued write, but revocation can't recall an admitted read or an already
appended write.

## Service namespaces

To share quotas across a fixed set of Services, configure every
server identically, including joining servers and recovery machines:

```yaml
namespaces:
  blue:
    services: [web, api]
    maxReplicas: 8
    maxCPU: 2000
    maxMemory: 4096
    maxDisk: 8192
    maxIOPS: 500
    scalers: [oncall]
    deployers: [release]
```

Requires TLS without `plain`. The policy lives in the server config, not
Raft. Restart each server after changing it. A leader with the old config
still enforces the old policy, so pause writes and wait for all servers to
agree before relying on the new limits or issuing credentials.

Each Service name can belong to just one namespace, even after deletion and
recreation. Names stay cluster-wide. Unlisted names have no quota. Without
[isolation](#isolated-namespaces), this policy doesn't restrict Jobs, node
placement or source references. The cluster token remains privileged.
`scalers` lists names eligible for a [single scale grant](cli.md#delegate-one-scale).
`deployers` lists names eligible for [one reviewed Service update](cli.md#delegate-one-service-update).
Neither list grants the other action or limits the separate `admin/blue`
role. For quota alone omit both lists and leave `admin/blue` unbound. Use
[`-n`](cli.md#select-a-service-namespace) to check membership on apply or filter reads.

`maxReplicas` is required and limits the sum of desired replicas. An absent
Service counts as zero, an omitted count as one. Use fixed counts, not
`every`. Each optional resource quota limits the sum of `replicas` times
that [reservation](objects.md#resources) per instance. The units are
millicores for `maxCPU`, MiB for `maxMemory` and `maxDisk`, operations per
second for `maxIOPS`. Omit a resource quota or set it to zero to disable
it. With a quota enabled, writing a Service with nonzero replicas requires
a positive reservation for that resource. The quotas don't count rollout
surge, `resources.limit` or actual usage.

Check existing Services before enabling quotas. Nothing evicts instances
or rewrites state. Existing missing reservations count as zero until the
next spec write. For each quota, if the total would exceed it, no member
can increase its share. You can still reduce it. An atomic apply can move
capacity between members. Deletes free quota once committed. The leader
checks writes including Git sync, autoscaling and rollbacks. Leave room for
the prior generation: a guard that can't restore it within quota ends
`incomplete`.

### Isolated namespaces

Use `isolation` for a team running offline computations on its own Linux
workers. Start with unused names and fresh [scoped workers](#scoped-workers).
Give each a separate credential, CPU and memory cgroup controllers and
`runtimes: [containerd]` on the host and in its static enrollment. No host
volumes, workspace enrollment, handoff or shared hosts. Start the workers
only after upgrading every server and installing identical policy:

```yaml
tuning: {audit: true}
namespaces:
  blue:
    services: [blue]
    maxReplicas: 2
    maxCPU: 200
    maxMemory: 128
    isolation:
      workers: [worker1]
      images: [example.com/project/run@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa]
      jobs: [blue-job]
      secrets: [blue]
      configs: [blue]
```

Replace the example digest in both files with an approved image. A cluster
operator provisions the sources. Issue only an [admin/blue grant](cli.md#administer-one-namespace)
to the team. For example, apply this with `nothing apply -n blue -f job.yaml`:

```yaml
kind: Job
name: blue-job
spec:
  run:
    image: example.com/project/run@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
    runtime: containerd
    user: "65532:65532"
  resources: {cpu: 100, memory: 64, limit: {cpu: 100}}
  env: {A: "${secret.blue.key}", B: "${config.blue.value}"}
```

- Workers, Jobs and sources are exclusive by kind and name. No other
  workload can use those workers or reference those sources. Keep Route TLS,
  Pool credentials and etcd users separate. Ordinary agent watches omit isolated
  sources. Before enabling isolation remove old references, restart agents
  and rotate any previously shared credentials. The signing
  Secret is never available. Treat all keys of each listed source as shared
  with the whole team. Use single-line values in `env`, not command arguments.
- Use the same template for a Service with fixed `replicas`. Jobs can set
  `retries`, `backoff`, `deadline` and `cancel`. Each Job reserves one slot
  and its resources until deleted by a cluster operator, even after exit.
  Avoid Job names ending in a hyphen and digits: they're reserved for
  generated Jobs. Both kinds require CPU of at least 10 millicores and
  positive memory. Caps must equal reservations. Memory defaults to that cap.
- Only `run` (image, runtime, user, optional in-container command, arguments
  and environment), `env` and `resources` are available on the template.
  No labels, ports, placement, host network, host mounts, `/nothing`, Job
  output file, probes or sidecars. The supervisor refuses to start without
  enforced CPU and memory limits. This is not a VM or a cap on total disk,
  processes, API traffic or overlapping generations. See [security](../SECURITY.md).

Policy changes do not migrate workloads. Revoke grants, stop and remove
members and outstanding assignments, remove conflicting source references
and retire the workers before reassigning names or changing boundaries.
Never mix policies during active use, including recovery or downgrade.

## Servers

`servers` is where an agent finds the cluster. A server whose `advertise`
isn't among the running servers joins them: it catches up as a learner,
then votes. `nothing raft` lists them, `nothing raft add HOST:PORT` and
`nothing raft remove HOST:PORT` change them by hand (one change at a
time), and `tuning.serverGC` drops a server that stopped answering, never
going below three.

To retain [cluster decisions](api.md#cluster-events), upgrade all servers
first, then enable either or both settings under `tuning` on each server.
The leader decides what to record. A server with the settings off still
replays recorded events but won't record new ones while leading. There's
no backfill.

`decisionEvents: true` records placement, stops, Node scheduling changes,
restart causes, maintenance dispatches and fleet restart and settle
transitions. Upgrade the supervisors too
for restart causes. Anyone who can read events can see these details
even after the object is gone.

`raftEvents: true` records elections and voter changes. Use
`nothing events --object Raft/cluster` and match `memberID` to the
`memberIDs` map in `nothing raft` on an enabled server. Keep the previous
mapping if you need to identify a removed voter.

A server that has just started holds the objects of its last snapshot
until a leader tells it how far its log is committed. It answers reads
(objects, watches, the etcd gateway) with 503 until then, and callers go
to the next server; `nothing raft` shows it as `caught_up: false`. An
agent leaves aside a server that is behind what it last saw, and takes it
only after a minute with nothing newer.

## Scoped workers

For new machines without preconfigured names, see [network enrollment](#network-enrollment).
For a static non-server, choose [expiring credentials](#expiring-worker-credentials)
for rotation without server restarts or a fixed credential as follows.
Generate a unique bearer credential: `worker-v1.` followed by 32
cryptographically random bytes in lowercase hex. Provision it only to that
worker's root-only `tokenFile`. On every server set `workersFile`
(`WORKERS_FILE` with zgap) to a root-only JSON file like this:

```json
{"worker1":{"tokenSHA256":"<sha256 of the full credential without a newline, lowercase hex>","address":"10.0.0.21:4650","ip":"10.0.0.21","os":"linux","arch":"arm64","labels":{"pool":"compute"},"runtimes":["exec"],"cpu":2000,"memory":4096}}
```

Match the worker's name and advertise address. The server sets placement
from this entry, including any `volumes`, `disk` and `iops`, rather than
trusting heartbeats.
Protect the digest: it authorizes agent callbacks, not server API calls.
Use TLS without `plain`, provision certificates separately, and authenticate
any etcd gateway. Upgrade all agents before switching credentials. Restart
servers one at a time with identical enrollments, then switch the worker.
During the transition logs, top and GC may be unavailable on older agents.
To revoke, remove the entry on every server and restart them (omit
`workersFile` for an empty set). Stop or isolate a removed host too:
revocation doesn't erase running processes, secrets or previous credentials.

The worker can heartbeat, report its own instance status and watch its
assignments with only their referenced Config and Secret keys, never the
signing Secret. It cannot serve ingress or DNS, even with the package
defaults, and rejects `tcpRoutes`. Don't use it for dynamic Pool membership.
A previously shared cluster token is still privileged: replacing a worker
file is not rotation of the key that seals existing Secrets.

### Expiring worker credentials

Set `workerKeysFile` (`WORKER_KEYS_FILE` with zgap) on each TLS server.
Keep `workersFile` as above, but omit `tokenSHA256` from every entry.
Those entries reserve the names, addresses and placement settings even
when no keys are active. Changing them still requires a rolling restart.
Upgrade both agent parts before adding the new setting. Install both files
on each server before restarting it. Keep the files identical across
servers and the clocks in sync.

Use [nothing worker credential](cli.md#worker-credentials) to make the
worker's `tokenFile` and a line for `workerKeysFile`. Keep that file in a
protected directory on local disk, mode `0600`, at most 1 MiB. Each
nonblank line starts with three whitespace-separated fields: the worker name,
the same lowercase digest as above and an exclusive UTC expiry like
`2030-01-02T15:04:05Z`. Only [one-run workers](#one-run-workers) need a
fourth field. No comments, duplicate names or duplicate digests.
An empty file disables all scoped workers. An unreadable, too permissive or
malformed file, including an unknown name, prevents startup. At runtime it
denies all scoped workers until fixed, not just the bad entry.

Replace the whole file by atomic rename on every server, including
followers. Don't edit it in place. Servers read it at authentication, after
waiting for a watch or write body and before starting an agent callback.
A follower and the leader both authenticate forwarded requests. Updates
aren't atomic across servers. A stale server can become leader. Requests
past the last check and open streams can finish.

The leader also reads the file on each placement pass. New assignments
and in-place restarts of stable ordinals need a valid key and a heartbeat
using that key in this leader's term. A new key can't use the previous
key's heartbeat. Renewing the same digest doesn't require a new heartbeat.
The leader checks expiry again before Raft append and rejects queued
writes if it has seen a different file or a failed read since the check.
A replacement after the last read can still race a write. Upgrade all
servers before relying on these placement checks.

- Activate a preapproved worker by adding its line. To renew, replace the
  expiry before it passes. To rotate, replace the whole line with a fresh
  one, install the matching token on the worker and restart both worker
  parts. Drain first if needed. Never reuse a key for another name.
- To revoke, remove the line. No server restart is needed. The worker
  loses access to new assignments and can be marked down after heartbeat
  timeout. Stop or isolate the host too. Server-side expiry doesn't stop
  processes, erase cached Secrets or invalidate the callback credential
  at the worker itself. Rotate that worker's token to change what it accepts.

### Network enrollment

Use this instead of `workersFile` for machines of the same size on a
separate network. Set up the policy once on every server, then add or
revoke individual workers by replacing `workerKeysFile` without a restart.
This is operator provisioning, not self-registration or a Pool bootstrap.

```yaml
workerNetwork:
  cidr: 10.1.0.0/24
  port: 4650
  template:
    os: linux
    arch: arm64
    runtimes: [exec]
    labels: {pool: build}
    cpu: 2000
    memory: 4096
workerKeysFile: /etc/nothing/worker.keys
```

1. Reserve `enrolled-` names and an unused private IPv4 subnet (`/16` or
   narrower) exclusively for these workers. Use literal IPs outside it
   for all Raft peers. Keep the template identical on every server. Omit
   `ip`, `address` and `tokenSHA256`. Upgrade every server, use TLS without
   `plain`, authenticate the etcd gateway and start with an empty private
   key file. Don't grant access during a mixed rollout.
2. Run `nothing worker enroll -dir new-host -ttl 6h 10.1.0.21` offline.
   Set `name` to the first field of `new-host/worker.key`, `advertise` to
   `10.1.0.21:4650` and `tokenFile` to a private copy of `new-host/token`.
   [Sign its certificate](tls.md) for the expected name and IP. The server
   supplies placement from the record and template, not the heartbeat.
   A stolen bearer works from elsewhere. Restrict access to the network.
3. Add the line from `worker.key` to the [expiring credentials](#expiring-worker-credentials)
   on **every** server by atomic replacement, then start the worker. One
   record per IP, including expired records. An out-of-range IP, duplicate
   address or mismatched name invalidates the whole file. The first
   heartbeat creates a Node. A live credential and a heartbeat confirming
   that Node version on the leader are required for new assignments.
4. Renew by changing only expiry. To rotate or replace, drain first,
   remove the record everywhere and isolate the old host. Wait for old
   assignments and routes to clear before reusing an address. Issue a new
   record, name and certificate. Never copy an old identity onto another
   machine. As with static keys, file changes are local, not replicated
   or audited by Raft. A stale server can still grant access after election.

For [one-run workers](#one-run-workers), set `workspaceOnly: true` in the
common template. The generated name binds the IP, key digest and Run pin.
For a Workflow with `dedicatedWorker: true`, use [worker provision](cli.md#provision-a-disposable-worker)
instead of step 2. The command claims the Run and calls your hook for
setup and teardown. Manual `worker enroll -run NAME/UID` without a claim
only works for ordinary workspace Runs. Select the template's exclusive
label on every job in that case.

### One-run workers

To reserve a static worker manually for one trusted `workspace: true`
Workflow Run without `dedicatedWorker`:

1. Upgrade all servers and agents first. Older controllers don't enforce
   the reservation and existing Jobs can lack the Run UID. Use a new worker
   name and address. In `workersFile` on every server, add `"workspaceOnly":true`
   to its placement entry. Use `workerKeysFile`, not a fixed digest. Restart
   the servers one at a time before granting access.
2. Give every build job a selector that only matches this worker, for
   example `placement: {nodes: {name: builder7}}`. Check that no other node
   or Pool matches. The reservation limits what the worker can take, not
   where the Run can go. Without a selector a general worker can take the
   first job, or a Pool can grow.
3. Start the Workflow. Once the Run is running and waiting for placement,
   read its `uid` with `nothing get run build-7 -o json`. For UID 123 use
   `nothing worker credential -dir build-7-key -ttl 1h -run build-7/123 builder7`.
   The fourth field of `worker.key` is the Run name and positive decimal
   UID, not the Workflow name or Run number alone. Install the line on
   every server and provision the worker as above. Keep its clock and the
   servers' clocks in sync. Allow time for any approval waits.
4. After completion, cancellation or expiry, stop or isolate the host.
   Use [nothing worker retire](cli.md#retire-a-one-run-credential) to
   prepare a file without that line. Install it on every server and
   dispose of the worker's disk. Use a new identity and key for a rerun.
   Never retarget a digest or reuse records after recovery.

The server sets `status.workspaceRun` on the Node. Only matching workspace
Jobs can land there, not every-node work or maintenance. Once the Run
ends, a valid key gets an empty watch and can't report status or heartbeat.
Collect logs and artifacts before then. Revocation and expiry aren't fencing.
Manual enrollment doesn't provision or destroy the machine. Neither method
isolates untrusted builds.
