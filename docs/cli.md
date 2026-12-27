# The CLI

On a node the commands need no setup: they read the servers, CA and
token from the agent's config (`/etc/nothing/agent.yaml`, or
`NOTHING_CONFIG`), the token only when that user can read it (run as
root, or put it in `NOTHING_TOKEN`). Elsewhere, or to override,
`NOTHING_ADDR` (comma-separated URLs), `NOTHING_TOKEN` and
`NOTHING_CACERT`.

```sh
export NOTHING_ADDR=http://10.0.0.11:4650 NOTHING_TOKEN=...   # off a node
nothing apply -dry -f examples/web.yaml
nothing apply -f examples/                 # every *.yaml in one atomic write
nothing get                     # every kind that has objects
nothing get services
nothing edit svc web            # save and quit to change the live service
nothing get instances -l team=web -w
nothing logs web-7f3a1           # one instance's log
nothing logs -f                  # follow every live instance
nothing logs -f -n 20 '^web-'    # the last 20 lines of each match, then follow
nothing top                     # htop for the cluster
nothing dns-check -resolver 10.0.0.53:53 primary.pg.nothing  # docs/network.md
nothing ui                      # move around the cluster, as k9s
nothing web -socket /run/operator/ui.sock -origin https://ops.example.com  # docs/web.md
nothing rollback service web    # previous spec by name, without a version check
nothing node drain node2
nothing node gc -dry node2       # unused images and finished instances' files it would remove
nothing secret set web databaseURL < url.txt   # one value, the rest kept
nothing run release -i ref=v1.2 -f   # a workflow's run, followed (docs/workflows.md)
nothing cancel release-42
nothing run thumbs -i image=a.png -k a.png -p 5   # a queue's item, by key and priority
nothing delete runs -l workflow=thumbs           # every object of a kind with the labels
```

To [delegate one start](workflows.md#delegate-one-start) with default inputs,
use `nothing promoter mint -run workflow/NAME/UID/VERSION [-ttl 5m] ACTOR`
and `nothing run NAME -uid UID -version VERSION`. Like `rollback`, `run`
rejects an empty `NOTHING_TOKEN` override or an unreadable configured CA.

To start a Workflow from a push, use [`nothing post-receive`](workflows.md#git-post-receive-hook)
on a Git server or [`nothing hook`](workflows.md#github-push-hook) for
signed GitHub events. Both accept a [push grant](workflows.md#push-grants)
from `nothing hook mint [-ttl 1h] workflow/NAME/UID/GENERATION ACTOR` or a
legacy Workflow run token, not agent credentials.
[`nothing artifact`](workflows.md#local-artifacts) stores and retrieves build
outputs by digest on the worker, without cluster access.
[`nothing commit-status`](workflows.md#github-commit-status) previews a GitHub
status from one exported Run and posts it only with the preview's approval digest.
[`nothing stage`](workflows.md#stage-a-build) prepares a digest-pinned Service
and attaches it to a Route with a second approval. `stage statement` hashes
an artifact offline for [signature verification](workflows.md#require-a-signed-package-statement).
[`stage publish`](workflows.md#publish-a-signed-package) checks the signature
and installs a copy under a local static file root.
[`nothing preview`](workflows.md#pull-request-previews) plans an expiring Service
and Route for a trusted image offline. Only `-approve DIGEST` creates them.
`nothing preview close NAME/UID -until PREVIEW_UNTIL` removes that pair
early using the values returned at creation.

`nothing edit service web` (or `nothing edit svc/web`) opens the live
labels and spec as YAML. Set `NOTHING_EDITOR`, `VISUAL` or `EDITOR`, in
that order of preference (default `vi`). Arguments work, for example
`NOTHING_EDITOR='code --wait'`. The editor must wait for you to finish.

Save and quit to apply. Quit without changes or empty the file to cancel.
In a terminal, invalid YAML reopens with the error at the top. Keep the
same kind and name. `-dry` checks what would change without applying it.
This edits the cluster, not your local manifests. The next `apply` of an
old file can undo it.

The CLI rechecks identity, generation and labels after the editor closes.
The server checks the UID and version at apply time, so even a status
write after that last read can cause a conflict. Older servers without
`/v1/apply-checked` refuse the edit. If the edit fails, the
CLI prints the path to your draft. On a conflict, run `edit` again and
bring your changes across to the current YAML.

Use `edit` for objects you apply yourself, not jobs created by a schedule
or run, or objects the cluster writes. Use `nothing secret set` for Secrets
so the editor never needs a copy of their values.

`nothing logs` with an instance's name prints its log as it is. With a
regexp or no argument it prefixes each line with the matching instance's
name (live instances only, or `-a` for finished ones too). `-n N` takes
the last N lines of each, all by default. `-run` picks a sidecar.

`-f` follows rotations in the directory where the request started. It
doesn't switch to a replacement directory. With an exact name, the
command ends when the stream closes normally. With a regexp or no
argument, it also picks up new instances and reconnects dropped streams
by name. Once a stream has returned data, that reconnect starts at the
end, so it can miss lines written in between.

`nothing top` shows every node's CPU and memory as meters, with a
sparkline of its recent CPU, its load, uptime and processes, then every live instance with the CPU,
resident memory and processes it uses on its node, refreshed every two
seconds (`-d`). When the nodes and the instances don't both fit, they
share the screen and each scrolls on its own: `tab` hops between them
(the one the keys move has the heading bar), and `j` `k` and the arrows
scroll it, as in `nothing ui`, with Page Up and Down (or `ctrl-b`
`ctrl-f`) a screen at a time and `g` `G` the top and the end. Keys sort
the list (`c` CPU, `m` memory, `n` name, `o` node, `r` restarts), `a`
shows finished instances too, space refreshes now and `q` quits. Off
a terminal, or with `-n N`, it prints N screens and stops. Instance CPU
is a share of one CPU, as in htop. An exec run counts its process tree
and group, and on a node with cgroups what's in its cgroup too; a
containerd run counts the processes in its cgroup; Apple's
container runs in a VM the node can't see into, so it shows `-`. Linux
nodes read `/proc`; macOS nodes ask `ps`, `vm_stat` and sysctl.

`nothing ui [KIND [FILTER]]` is a live view to move around in, as k9s is
for Kubernetes: a list of one kind (instances unless you name one) that
changes as soon as the cluster does, through blocking queries, with the
cluster's leader, nodes and use above it. `:svc` (any kind, tab
completes) lists another, `/` filters as you type, `j` `k` and the
arrows move, Enter goes in (a service's, job's, route's or node's
instances, a schedule's jobs, a workflow's runs, a run's jobs, an
instance's log) and Esc comes back. `d`
shows an object's YAML with its history, `l` an instance's log as it
comes (`s` the next sidecar, `w` wraps, `/` searches), `ctrl-d` deletes
and `b` asks before [rolling back](#checked-rollback) the selected version
one generation. `c` `u` and `r` cordon, uncordon and
drain a node, `t` runs a schedule's job or starts a workflow's run, `s`
cancels a run or a job after asking and `x` reveals a secret.
Instances and nodes have CPU and memory columns from `/v1/top`;
`N` `A` `C` `M` sort by name, age, CPU and memory. `?` lists the keys.
It needs no module past the standard library: the terminal is set raw
and drawn with escape codes.

## Checked rollback

```sh
nothing get service web -o json
nothing rollback service web -to 3 -uid 7 -version 20
```

Read `uid` and `version` from the object and choose a `generation` from
its `history`. The example restores the spec of generation 3 only if the
Service still has UID 7 and version 20. A replacement or any write, even
a status update, invalidates that review. Read the object again before
retrying. Supplying either pin requires both and a positive `-to`.

`nothing ui` uses the same check. Press `b` on a list row to see the
source and target generations and version. Confirmation uses that version
even if the list refreshes. Both clients require servers with the
[restore endpoint](api.md) and never retry a checked request as unchecked.

Without either pin, `nothing rollback KIND NAME [-to GEN]` still targets
by name. Omitting `-to` restores the preceding spec. A [rollback](objects.md)
creates a new generation, not a restore of data or dependent objects.
`rollback` rejects an empty `NOTHING_TOKEN` override and an unreadable
configured CA. Unset `NOTHING_TOKEN` to use the agent credential.

### Delegate one rollback

An administrator can delegate a checked Service or Route rollback. Upgrade
all servers and [switch to TLS](tls.md#switch-a-running-cluster) first.
Review the current object and retained spec before minting. Use the
cluster token locally, with shell tracing off:

```sh
approval=$(nothing promoter mint -rollback service/web/7/20/3 -ttl 5m on-call)
```

The scope is `service/NAME/UID/VERSION/GEN` or `route/NAME/UID/VERSION/GEN`.
Use positive decimal numbers without leading zeros. Minting doesn't check
the cluster. Never take the scope from an untrusted job or guess a future
version. The same [name and lifetime limits](#delegate-one-promotion) apply.

Pass only the resulting credential through a secret store. Set it as
`NOTHING_TOKEN` on the receiving side, configure the cluster CA and only
HTTPS server addresses, then run:

```sh
nothing auth can-i rollback service/web/7/20/3 &&
  nothing rollback service web -uid 7 -version 20 -to 3
```

This grants no reads, promotion or rollback by name. A successful restore
changes the version. After a conflict or lost reply, have the administrator
check the result and [events](api.md#cluster-events) before issuing another
credential. The rollback pauses Git sync for managed objects and clears
staged Route approvals. It doesn't start a rollout guard.

## Select a Service namespace

With the cluster token and HTTPS servers, select a [configured group of
Services](cluster.md#service-namespaces) by name:

```sh
nothing get services -n blue -l team=web
nothing get svc web -n blue -o yaml
nothing apply -n blue -dry -f web.yaml
nothing apply -n blue -f web.yaml
```

`apply -n` rejects the whole batch if any object isn't a listed member.
`get -n` takes Services or, for [isolated namespaces](cluster.md#isolated-namespaces)
with Jobs, `nothing get jobs -n blue`. It supports `-w` with the cluster
token and won't return objects outside the group. An unknown namespace is an error. Neither
command creates a namespace or changes ownership. Without `-n`, reads and
writes stay cluster-wide. Quotas apply either way.

## Administer one namespace

The grant allows repeated reads, creates and updates, not just a reviewed
change. Unless [isolation](cluster.md#isolated-namespaces) is enabled, use
it only for trusted administrators: they can run arbitrary code, including
code that reads Secrets or takes over a node. For a release handoff, prefer [one reviewed Service update](#delegate-one-service-update).

Upgrade every server and the CLI first. Configure HTTPS without plain
fallback, [namespace `blue`](cluster.md#service-namespaces),
`tuning.audit: true` and an [operator role](cluster.md#operator-roles)
binding `ops` to `admin/blue` on every server. With the cluster token,
capture the grant locally and pass it privately:

```sh
grant=$(nothing admin mint -n blue -ttl 5m ops)
```

The lifetime defaults to five minutes (whole seconds, 1s to 15m).
With the grant in `NOTHING_TOKEN` and only HTTPS servers configured:

```sh
nothing auth can-i admin namespace/blue &&
  nothing get services -n blue &&
  nothing apply -n blue -dry -f web.yaml
```

After reviewing the result, run `nothing apply -n blue -f web.yaml`.
`-n` is required. No watches, deletion or cluster-wide API access. Applies
must fit the namespace quotas and can't target Git-managed Services,
previews, sets or generated objects. Check the dry run before applying:
it doesn't lock the version. Audit records identify the credential as
`admin/ops`. Revoking it doesn't stop workloads already deployed.

## Delegate one scale

On a [namespaced Service](cluster.md#service-namespaces), an administrator
can authorize a named operator or automation to change just `replicas`.
Review the current UID, version and spec first. For example, to change
`web` in `blue` from one to three replicas at UID 7, version 20:

```sh
approval=$(nothing promoter mint -scale blue/web/7/20/3 -ttl 5m oncall)
```

Pass the credential privately to `oncall`, listed in `blue.scalers`.
With that credential as `NOTHING_TOKEN` and only HTTPS servers configured:

```sh
nothing auth can-i scale blue/web/7/20/3 &&
nothing scale blue/web/7/20/3
```

The permission check doesn't test quota or freshness. The write checks both,
including `minAvailable`. Zero can stop a Service. Only use this for an
Service without a rollout guard or autoscaling policy. Git, previews,
managed sets and either side of a canary split block the write.
It grants no reads or general apply. On conflict or lost reply, check the
current version before minting another credential. Even a status change
can invalidate the review. With auditing enabled the actor is `promoter/oncall`.

## Delegate one Service update

An administrator can authorize a named deployer to submit one reviewed
file without granting `apply` or read access. Start with an existing
[namespace member](cluster.md#service-namespaces) that isn't managed by
Git, a preview or a set. Review its current UID and version and the entire
replacement manifest, including labels, code, permissions and Secret
references. Pin images by digest. The grant pins the file bytes, not
mutable dependencies or the contents of referenced Secrets and Configs.

For `web` in `blue` at UID 7, version 20, use one YAML file up to 1 MiB:

```sh
nothing apply -n blue -dry -f web.yaml &&
  digest=$(shasum -a 256 < web.yaml) &&
  scope="blue/web/7/20/${digest%% *}" &&
  approval=$(nothing promoter mint -deploy "$scope" -ttl 5m release)
```

Send `scope` and the unchanged file to `release`, listed in `blue.deployers`.
Pass the credential privately. With it in `NOTHING_TOKEN` and only HTTPS
servers configured, the deployer runs:

```sh
nothing auth can-i deploy "$scope" &&
  nothing deploy -f web.yaml "$scope"
```

The server checks the file digest, Service name, UID, version and quota.
Even whitespace changes need a new digest. The spec must change. Success
reports the committed generation, not rollout readiness. Check the Service
before reissuing after a conflict or lost reply. With audit enabled the
actor is `promoter/release`.

## Service accounts

On every server, configure the same private [operator roles file](cluster.md#operator-roles)
with separate roles for monitoring and deployment, for example:

```text
role monitor read/status read/metrics
serviceAccount sa-monitor monitor 2026-01-01T00:00:00Z
role ship deploy/blue/web
serviceAccount sa-release ship 2026-01-01T00:00:00Z
```

Mint offline with the cluster token and the same private file. Capture
stdout privately. Give the workload only the short-lived grant, not the
cluster token. One grant covers one read (`status`, `metrics` or `targets`)
or one reviewed deploy (`scope` is `NAMESPACE/SERVICE/UID/VERSION/SHA256`).
Use a whole-second lifetime of 1s to 15m, default 5m.

```sh
monitor=$(nothing auth service-account mint -roles "$file" -allow metrics sa-monitor)
ship=$(nothing auth service-account mint -roles "$file" -deploy "$scope" sa-release)
```

Use as the HTTPS bearer. Deploys require `tuning.audit: true` and the account
in the namespace's `deployers`. Use `auth can-i` with the same scope. See
[revocation and binding changes](api.md#service-accounts).

## Check permissions

```sh
nothing auth can-i deploy service/web
nothing auth can-i run workflow/release
nothing auth can-i reveal secret/db
```

Checks the current bearer token on one server over HTTPS. It prints `yes`
and exits 0 for permission, `no` and exits 1 for denial (including an
expired, revoked or unknown token). A failed check exits 1 without a
decision on stdout. Unset `NOTHING_TOKEN` to use the agent credential.
Setting it to an empty string is an error. Every configured server must
use HTTPS. The command won't follow redirects or ignore a bad CA file.

| Action | Resource |
| --- | --- |
| `get` | `status`, `metrics`, `targets`, `events`, `audit`, `upgrade/status`, `canary/NAME/UID/GENERATION`, `rotation/NAME/VERSION` or `KIND/NAME` |
| `admin` | `namespace/NAME` (workload administration with `-n`) |
| `apply` | `KIND/NAME` for kinds accepted by `nothing apply` |
| `deploy` | `service/NAME` (general apply) or `NAMESPACE/SERVICE/UID/VERSION/SHA256` ([one reviewed update](#delegate-one-service-update)) |
| `scale` | `NAMESPACE/SERVICE/UID/VERSION/REPLICAS` (one checked scale) |
| `stage` | `route/NAME` (administrator preview and write) or the `deployment` digest of [one signed stage action](workflows.md#delegate-a-signed-stage-action) |
| `preempt` | `instance/NAME` (check or request a stop) |
| `promote` | `route/NAME/VERSION/WEIGHT` (one manual canary step) |
| `rollback` | `service/NAME/UID/VERSION/GEN` or `route/NAME/UID/VERSION/GEN` (one checked rollback) |
| `run` | `workflow/NAME` (regular start) or `workflow/NAME/UID/VERSION` (checked start) |
| `push` | `workflow/NAME` (hook start with a Git commit ID) |
| `preview` | `preview/APP/APPROVAL` (create an exact [PR plan](workflows.md#github-pull-request-hook)) |
| `reveal` | `secret/NAME` |
| `heartbeat`, `report` | `node/NAME` (heartbeat or instance status) |
| `watch` | `assignments` (a scoped worker sees only its own) |
| `export` | `snapshot` |

The [check](api.md#check-permissions) doesn't read the object or run the
operation. It checks permission, not existence, manifest validity, node
address conflicts or leader readiness. During rotation servers can disagree.
Set `NOTHING_ADDR` to one trusted server at a time to check each. For
named credentials, the server checks the token and the applicable
[operator role](cluster.md#operator-roles). Minting is offline and doesn't
check the role.

## Delegate read access

With the cluster token, issue a [named observer](api.md#named-observers)
locally. Capture stdout and deliver the token privately. For example, to
let someone check recent changes but not read metrics or scrape targets:

```sh
observer=$(nothing observer mint -allow events,status -ttl 10m on-call) &&
  NOTHING_TOKEN="$observer" nothing auth can-i get events &&
  NOTHING_TOKEN="$observer" nothing events --object Service/web --since 30m
unset observer
```

`-allow` replaces the default `status,metrics,targets`. An `events` grant
covers the whole cluster, not just the filter in the command. To check a
rollout without granting access to Node objects:

```sh
(
  observer=$(nothing observer mint -allow upgrade/status -ttl 10m release) &&
    NOTHING_TOKEN="$observer" nothing auth can-i get upgrade/status &&
    NOTHING_TOKEN="$observer" nothing upgrade status -target v0.3.2
)
```

Use HTTPS for all servers. `observer mint`, `events`, `upgrade status`,
[`canary check`](#check-a-canary) and `secret check` reject an empty
`NOTHING_TOKEN` override and an unreadable or invalid configured CA.

## Check Secret rotation

`nothing secret check [-o json] NAME/VERSION` compares task launches with
one Secret object version. Enable `reportSecretVersions` on the nodes
[before launching the tasks](api.md#task-launch-versions). With the cluster
token, review `version` in `nothing get secret db -o json` after a change.
For example, for version 42:

```sh
nothing secret check db/42
```

To delegate just this check, capture a short-lived credential privately:

```sh
observer=$(nothing observer mint -allow rotation/db/42 -ttl 10m on-call)
```

Give the checker only that credential as `NOTHING_TOKEN`, the CA and HTTPS
addresses. If [operator roles](cluster.md#operator-roles) are enabled,
`on-call` needs `read/rotation/db`.

```sh
nothing auth can-i get rotation/db/42 && nothing secret check -o json db/42
```

The leader counts references in nonterminal Instances, including sidecars.
`current` and `earlier` count tasks reported running with the requested or
an older version. `unknown` includes tasks not running, missing or newer
launch versions and nodes without a fresh heartbeat this term. `files`
counts Instances with file references, not individual files.

The check succeeds only with at least one current task and all other counts
zero. A new Secret version needs a new check and grant. The check doesn't
restart tasks or prove the application used a value. Reports can lag, a
change to an unrelated key can leave a task on an earlier version, and
file reloads aren't verified. Inspect the [console report](web.md#check-secret-rotation)
and check the application before retiring credentials.

## Scheduling history

```sh
nothing events --object Instance/web-1 --since 1h
nothing events --object Job/patch --since 1h -o json
```

With [`decisionEvents`](cluster.md#servers) enabled, look for `decision`
for the assignment, stop or restart cause, or maintenance step. `node`
is the assigned node or maintenance target. Fleet upgrades record `restart`
while waiting for the target supervisor to switch versions and `settle`
when checking the new version. A target already on that version can go
straight to `settle`. Neither event proves a process restarted.
Use `explain` for current placement constraints, not the conditions at the
time of the event.

## Export the audit trail

```sh
nothing auth can-i get audit
nothing audit
nothing audit --since 41
```

Upgrade all servers first, then enable `tuning.audit: true` on each.
Use the cluster token. `can-i` checks permissions, not whether auditing is
on. The [audit page](api.md#mutation-audit) is JSON, oldest first. Protect
it like an inventory: names and activity can be sensitive.

For continuous export, save the first page without `--since`. After storing
all its records, pass its `index` as `--since` on the next read. Several
records can share one index. Export often enough to keep up with status
writes too. If the window has moved past your cursor, the command fails
rather than skipping writes. Record the gap and start a new export without
`--since`. Start a separate archive after disaster recovery: indexes in
a replacement cluster can overlap the old cluster's.
## Raft history

```sh
nothing events --object Raft/cluster --since 1h
nothing raft
```

With [recording enabled](cluster.md#servers), compare the election and
voter change IDs with `memberIDs` in the current status. An `events`
observer can read the history but also needs `status` for that mapping.
An empty list doesn't prove the leader stayed the same: recording defaults
to off and the [event window](api.md#cluster-events) is bounded.

## Manual preemption

```sh
nothing why-pending
nothing preempt web cache-31abc
# Review the JSON, then pass its approval field within one minute:
nothing preempt web cache-31abc -approve PLAN
nothing events --object Instance/cache-31abc
```

Use the full cluster token over HTTPS. The first call makes no changes.
It names the waiting Service, the Instance to stop, its UID, node and
owner, and how many ready replicas the owner would keep (`remaining`)
against `minAvailable`. Check `requested: false` before approving.

- `web` must be short of a replica, `priorityClass: high`, with no node
  that fits and no pending [node loss replacement](objects.md#recovery-nodes).
  The leader simulates placement after the named stop, including
  earlier high-priority Services. `web` must get the freed slot.
- `cache` must have [opted in](objects.md#placement), be fully ready and
  keep at least its floor. Both Services need fixed, current replicas, all
  existing copies ready through `minReady` with no active roles. No moves,
  rollout guards, canaries, previews, Git holds, offline or stable copies.
  Replicas on Pool nodes, scoped workers, supervisor-only or cordoned
  nodes don't qualify.
- Wait for maintenance and other Service stops to finish, all Raft voters
  to catch up and every schedulable node to heartbeat in the current term.
  Workers using `workerKeysFile` must heartbeat with their current keys.
  The leader checks again on approval. A leadership change or a new version
  of either Service, their Instances or the nodes they run on invalidates
  the plan. A concurrent placement or status write can also cause a 409.

`requested: true` means the stop request committed, not that the instance
has stopped. The owner still wants the same replica count. Nothing reserves
capacity: after the agent reports the stop, the next pass places work from
then-current state. The low-priority Service can stay short, and pending
work can still grow a Pool. If the response is lost, check the Instance and
its `preemptionRequested` event before making another plan.

## Worker credentials

```sh
nothing worker credential -dir worker1-new -ttl 24h worker1
nothing worker credential -dir build-7-key -ttl 1h -run build-7/123 builder7
nothing worker enroll -dir new-host -ttl 6h 10.1.0.21
```

Run offline in a trusted directory. `-dir` must not exist. `-ttl` defaults
to `24h` and accepts `1m` through `720h`. The command creates a private
directory (`0700`) with two files (`0600`) and prints neither:

- `token` goes to this worker alone as its `tokenFile`.
- `worker.key` is one line for the servers' `workerKeysFile`. Protect it
  like the token: the digest authorizes callbacks.

Use `credential` with a preapproved name, or `enroll` with a private
IPv4 address for [network enrollment](cluster.md#network-enrollment).
For `enroll`, set the worker's name to the first field of `worker.key`.
A new invocation makes a different identity even at the same IP.
Only for a [one-run worker](cluster.md#one-run-workers), supply
`-run NAME/UID` with the exact workspace Run from `nothing get run NAME -o json`.
The command doesn't contact the cluster or check that the Run exists.

Nothing is enrolled until the servers accept the record. See
[expiring worker credentials](cluster.md#expiring-worker-credentials) for
TLS, placement, activation, renewal and revocation. Expiry is enforced by
the servers' file, not encoded in the worker token. Don't copy the digest
into a fixed enrollment if you need it to expire. If the command fails,
discard any partial output and use a new directory.

### Provision a disposable worker

Run on a trusted provisioning machine, not the builder. Upgrade every
server and agent first. Configure [network enrollment](cluster.md#network-enrollment)
with `workspaceOnly: true`, HTTPS without plain fallback and a private
`workerKeysFile` on each server. Use the cluster token. Reserve an unused
IP in that network. Start a [Workflow](workflows.md) with `workspace: true`
and `dedicatedWorker: true`. Once its Run is `running`, read its `uid`:

```sh
nothing get run build-7 -o json
nothing worker provision -run build-7/123 -dir /var/lib/builders/build-7-123 \
  -hook /opt/builders/worker -ttl 1h 10.1.0.21
```

The foreground command creates a new private directory with `token` and
`worker.key` as for `enroll`, plus `ip` (one line). It claims the Run for
that generated name through Raft before starting the hook. Two provisioners
can't win the same Run. The claim doesn't reserve the address across Runs.
`-ttl` defaults to `1h` (`1m` to `720h`) and bounds setup and waiting.

Supply a local executable, not a symlink or a group- or world-writable
file. Use clean absolute paths under trusted parents, outside the checkout.
The command runs the hook directly with the new directory as its working
directory, only `PATH=/usr/bin:/bin` in the environment and all three
standard streams on `/dev/null`. These are the two calls:

- `HOOK up DIR`: install the exact `worker.key` on every server, provision
  the host with a fresh certificate and a private copy of `token`, and
  start the agent. Follow the network enrollment checks, including one
  record per IP. Never send the policy or cluster token to the builder.
- `HOOK down DIR`: stop or isolate this host, [retire the exact record](#retire-a-one-run-credential)
  everywhere and destroy this machine and disk. Handle partial setup and
  repeated calls. Record ownership in `DIR` before making changes. Never
  delete by IP alone. Serialize all policy edits across both calls.

Each call has five minutes. Don't leave background children. The command
checks the claim every five seconds, including during setup. A terminal
Run interrupts setup. On setup or polling failure, interrupt, termination
or timeout it tries to cancel only its own claimed Run. After attempting
setup it always attempts `down` with a separate timeout. Success requires a
successful Run and cleanup. It removes the local token on return. Protect
`worker.key` and hook state until teardown is verified.

A crash or `SIGKILL` can skip cleanup. If cancellation or teardown is
uncertain, compare the Run UID and `spec.worker` with `worker.key`, cancel
only the matching Run, verify isolation and revocation on every server and
finish teardown. Never transfer a claim. Rerun with a new identity.

### Retire a one-run credential

```sh
nothing worker retire -key build-7-key/worker.key -keys worker.keys -out worker.keys.new
```

Run offline as the trusted provisioner. Use the saved `worker.key` from
`credential`, `enroll` or `provision` with `-run`, not the token, and the current complete
policy. Use separate private regular files (at most 1 MiB each) in a trusted
directory. The command prints neither file and creates a new `0600` file.
It never overwrites a file or edits the live policy.

The name, digest, UTC expiry and Run name/UID must all match, even after
expiry. Missing, rotated, renewed or ordinary credentials fail, as do
malformed records and duplicate names or digests. All other lines stay
byte-for-byte unchanged.
Removing the only line leaves an empty policy, which disables all scoped
workers. The command checks record syntax, not server placement, enrollment
addresses, Run status or whether the policy is current.

Serialize all policy changes from reading the current file through installing
and verifying the replacement on **every server**, including followers. Use
atomic rename on each server. A stale copy can restore revoked access. The
command doesn't distribute the file, fence the worker or destroy the machine.
Stop or isolate the host and dispose of its disk separately.

## Promote a Route

```sh
nothing get routes
nothing promote web -version 41 -weight 100
```

For a [manual canary step](network.md#stage-a-canary), use the version
and target from `approve 100% at version 41` in `get routes`, not the
spec generation or current weight. The leader rechecks readiness and any
[HTTP traffic limits](network.md#check-http-traffic-before-promotion), then
commits just that step. Later automatic steps still run. With `observe` on
100%, approval switches traffic but `verifying` or `timed` continues until
the final HTTP check passes or rolls back. A `timed` plan must pass by
`status.deadline`. Approval doesn't extend it. If the command fails or loses its reply,
check the Route again before deciding whether to retry. Never substitute a
newer version without reviewing it.

### Delegate one promotion

After reviewing the offer, an administrator can give a person or CI job
permission to approve just that step without giving it the cluster token.
Mint locally with the cluster token after [switching all servers to TLS](tls.md#switch-a-running-cluster).
Capture stdout privately, with shell tracing off.

```sh
approval=$(nothing promoter mint -route web -version 41 -weight 100 -ttl 5m release)
```

Pass only the resulting credential through a secret store. On the receiving
side set `NOTHING_TOKEN` to that credential, configure the cluster CA and
only HTTPS server addresses, then run:

```sh
nothing auth can-i promote route/web/41/100 &&
  nothing promote web -version 41 -weight 100
```

Minting doesn't check the offer or contact a server. The name (`release`
here) is a lower-case DNS label up to 63 characters. The lifetime defaults
to `5m` and must be whole seconds from `1s` to `15m`. Keep clocks in sync.
The credential can't read the Route or check the result. Review any new
offer separately. [Cluster events](api.md#cluster-events) identify the
credential, not the person who used it.

### Check a canary

For a CI check, pin the `uid` and `generation` from the reviewed staged
Route (`nothing get route web -o json`). Unlike the `version` used for
approval, these stay the same as traffic moves. A replacement changes the
UID and a spec change advances the generation. Don't look up new pins on
retry.

```sh
nothing canary check web/7/2
```

This checks once. It exits zero only for `promoted` at 100% with both
pinned Services ready, the canary backends unchanged and fresh heartbeats
on the leader for the Nodes in both pools. A hold, `verifying` or `timed` at 100%,
rollback or a lost quorum means a nonzero exit. `-o json` prints the
result even when `confirmed` is false. The check doesn't wait for every
ingress to install the change or send test traffic. It can't rule out a
later rollback.

To delegate only this check, upgrade every server and the CLI first.
With the cluster token, capture the observer credential privately:

```sh
observer=$(nothing observer mint -allow canary/web/7/2 -ttl 10m release)
```

Give CI only that credential as `NOTHING_TOKEN`, the cluster CA and HTTPS
addresses. The observer can't approve a step or read the Route object.

```sh
nothing auth can-i get canary/web/7/2 &&
  nothing canary check -o json web/7/2
```

## Git drift

`nothing drift`, `nothing sync` and the optional [console comparison](web.md#compare-with-git)
require Git 2.45 or newer for `--no-lazy-fetch`.

```sh
nothing drift -repo . -dir manifests -set prod
nothing drift -repo . -dir manifests -set prod -approve FULL_COMMIT_ID
```

The first command compares a trusted local checkout's `HEAD` with the
cluster. It prints the commit and the names of missing or changed objects,
not their values. Drift or a failed comparison exits nonzero. No fetch,
working tree edits or uncommitted files enter the comparison. `-repo`
defaults to the current directory. Give a repository-relative directory
of `.yaml` or `.yml` files. No recursion, symlinks or submodules. Limits:
1024 entries, 256 objects, 1 MiB per file and 8 MiB total. The encoded
request must also fit in 8 MiB.

Use `labels: {gitset: prod}` on every manifest. Only Services, Routes,
Configs, Schedules and Workflows are supported. A name already in use
outside the set can't be adopted. An object in the set but missing from
Git is an orphan: resolve it separately. The command never prunes and
won't apply anything while there are orphans.

Review the commit before approving its full ID. Approval pins the Git
input, not the previous preview. The second invocation compares again and
applies that comparison in one [checked write](api.md#checked-apply).
A concurrent change can abort it. Recheck drift after an error. Don't
manage the same replica count from both Git and `autoscale`. If there's
a [Repository](#repository-policy) for the set, compare here but write
with `sync -repository` instead.

## Git sync

Use `sync` to record the approved revision or run periodic comparisons.
It defaults to the [same checkout, inventory and limits](#git-drift) as `drift`.
Upgrade all servers first: older leaders can lose source and rollback
metadata. Use verified HTTPS addresses and a cluster token even for
preview, which calls the dry checked apply endpoint. A bad configured CA,
an empty `NOTHING_TOKEN` override or a redirect fails the request.

```sh
nothing sync -dir manifests -set prod --preview
nothing sync -dir manifests -set prod -approve FULL_COMMIT_ID
nothing sync -dir manifests -set prod --preview -interval 1m -o json
nothing sync -dir manifests -set prod -approve FULL_COMMIT_ID -interval 1m
```

Choose `--preview` or `-approve`, never both. Preview reports differences
without writing and exits successfully for ordinary drift. `source` means
only the recorded commit or rollback hold would change, not the generation.
A write records the full commit on each object. `drift` compares labels
and specs only and doesn't record a source. A live edit that changes the
spec or labels clears the recorded commit.

`-interval` runs in the foreground, immediately and then 10s to 24h after
completion. Each pass has a one-minute timeout. Preview follows local
`HEAD`. An approved pass checks `HEAD` at the start and again before sending
changes. It only sends the approved manifests, even if the checkout moves
while the request is in flight. No changes means no write. Stop the old
writer before switching commits. A periodic writer refuses a different
recorded commit: approve the new commit once without `-interval` first.
It can still replace live edits and recreate deleted objects.

A manual spec rollback or a Service guard rollback pauses Git writes for
the set. Run `--preview`, review every `paused` object and fix Git first.
Then use `-approve FULL_COMMIT_ID -resume` once without `-interval` to
apply the whole set and clear its holds. A hold lives on the rolled-back
object, not on a deleted object or one moved out of the set. A Route
canary that reverts traffic without changing the spec doesn't pause sync;
syncing the same spec doesn't restart that plan.

`-o json` prints one report per comparison with `time`, `gitset`, `commit`,
`result` and nonempty lists of object names (`missing`, `changed`,
`sourceOnly`, `orphans`, `held`). Results are `inSync`, `preview`, `applied`,
`blocked` or `unconfirmed`. A hold, orphan, changed approval, failed read
or write stops the loop with a nonzero exit. Early errors can have no
report. Check live state before retrying an unconfirmed write.

### Track a remote branch

Use `-remote` and `-branch` together instead of `-repo`. For example:

```sh
nothing sync -remote ssh://git@git.example.com/ops/deploy.git -branch main \
  -dir manifests -set prod -preview -interval 1m -o json -alerts
```

Use a trusted repository and a simple branch name, not a ref or tag. Each
pass fetches the tip into a new private temporary directory without checking
out files or following submodules. Budget disk and bandwidth for the whole
shallow fetch, not just the manifest limits. The one-minute timeout includes
Git. Use anonymous HTTPS without redirects or SSH with the default user or
`git`. SSH uses the account's default keys and requires a known host key.
Use a dedicated read-only deploy key. No agent, prompts, Git configuration,
SSH config, URL passwords, query strings or local paths.

Preview follows the branch. For a write, replace `-preview -alerts` with
`-approve FULL_COMMIT_ID`. An approved writer checks the branch again
before a write and stops on a different tip. Git and the cluster aren't
locked together. A push during the write can't substitute new content.

`-alerts` requires `-preview -o json`. Route lines with an `alert` field
to your monitor. `drift` means the first difference, including source only,
and `resolved` the first clean comparison after drift. State resets on
restart. `blocked` and `failed` stop the loop. A failed pass can have an
empty commit. Monitor process exit too: setup or output failures can leave
no report. Nothing sends a notification outside stdout.

### Repository policy

Apply a `Repository` separately from the manifests it tracks. Its name is
their `gitset` (up to 50 characters). Don't put a `gitset` label on the
policy itself. Run `nothing sync` on a trusted machine with a cluster
token. Applying the policy alone doesn't start a timer or authorize a
server to fetch it. The [remote branch](#track-a-remote-branch) limits
and tip checks still apply. The URL is visible to cluster readers.

```yaml
kind: Repository
name: prod
spec:
  url: ssh://git@git.example.com/ops/deploy.git
  branch: main
  path: manifests/
  interval: 1m
  mode: report
  prune: false
```

```sh
nothing apply -f repository.yaml
nothing get repositories
# After checking the source and policy, use the displayed name, UID and version.
nothing sync -repository prod/12/42 -preview -watch -o json -alerts
```

- `report`: preview only. In any mode `-preview` follows the branch and
  never writes. Omit `-watch` to compare once.
- `approval`: preview, review the commit and run `nothing sync -repository
  prod/12/43 -approve FULL_COMMIT_ID` once. The version here and below is
  an example. Use `-resume` only for a reviewed rollback hold.
- `sync`: add `approvedCommit: 'FULL_COMMIT_ID'` to the spec. Run
  `nothing sync -repository prod/12/44 -reconcile` once, then add `-watch`
  to repair drift at that commit. It won't deploy a new branch tip or
  overwrite a different recorded commit on a timer. Use `-approve` with
  that same ID for a one-shot write or to resume a hold.

Use a relative manifest directory and an interval of `10s` to `24h`.
Pruning isn't supported. Don't supply source or interval flags with
`-repository`. Each pass rereads the policy before fetching. Editing or
recreating it requires a new pin. Stop the old writer and review the new
policy before restarting, including after restoring a backup. Never
generate pins from an unreviewed API response. Deleting the policy allows
ordinary unpinned Git writes again. It doesn't delete set members.

### Agent reconciliation

Instead of running `sync -watch`, you can pin up to eight distinct sets in
`agent.yaml` on each server. Omit `gitRepositories` to leave it off. This
requires `server: true`, TLS without `plain`, no scoped workers and a
trusted Git 2.45 or newer on the agent's PATH. Use only reviewed anonymous
HTTPS sources. SSH, redirects, local credentials and local checkouts aren't
supported. Limit outbound access and allow disk space for a shallow fetch
per set. No credentials or manifests belong in the pins.

```yaml
gitRepositories:
  - pin: staging/12/42
  - pin: prod/15/47
    approvedCommit: '0123456789abcdef0123456789abcdef01234567'
```

Review the exact Repository version, URL, branch, directory and policy
before configuring a pin. Use the same list on all servers and restart
control after editing it. Only the ready Raft leader runs comparisons,
not the split supervisor. It checks each pin before fetching, waits the
Repository interval between passes and cancels work on a term change or
shutdown. A new leader starts fresh. A changed or missing policy can't
select a new remote. Remove old pins before a restore and review again.

A pin alone previews in `report`, `approval` or `sync` mode. Use the CLI
for one-shot approval. To enable repairs, set `approvedCommit` on the
server pin and the `sync` Repository to the same full commit ID. The
branch tip must match it, including after dry run. The same checked apply,
version guard, rollback holds and timer restrictions as `sync -reconcile
-watch` apply. No automatic resume or pruning. Deploy a different recorded
commit with a reviewed one-shot sync first.

The leader logs one summary per pass with the set, result, commit when
known and drift counts. Preview alerts mark `drift` and `resolved` once
per transition within a term. `blocked`, `unconfirmed` and `failed` need
review. An unconfirmed write stops that set for the term. Recheck drift
before restarting control. Use `nothing sync -repository NAME/UID/VERSION -preview -o json`
for object references. Don't run a second writer for the same set.

### Open a draft PR

On a separate machine use a fine-grained or installation token for that
repository with Contents read and Pull requests write in `NOTHING_GITHUB_PR_TOKEN`.
Leave cluster, run, hook and status credentials unset. Push a topic branch
in the same repository. Use the base commit from [Git drift](web.md#propose-a-change-on-github):

```sh
nothing pr -repo org/deploy -base main -at BASE_SHA -head work/web
# Review both SHAs, their diff and the draft fields before approving.
nothing pr -repo org/deploy -base main -at BASE_SHA -head work/web -approve DIGEST
```

Both commands read branch tips from api.github.com. Only approval creates
a draft. The digest covers the repository, draft and both full SHA-1 IDs.
GitHub takes branch names, so a push can race creation. The command checks
the resulting tips and reports a mismatch, but the draft can still exist.
Inspect GitHub before retrying. Protect both branches and review the final
diff before merging. No merge, push, cluster write or sync runs here.

For [submission from Git drift](web.md#submit-a-draft-from-the-console),
`nothing pr serve -socket PATH -repo OWNER/REPO -base BRANCH` runs the same
checks behind a private Unix socket. Only that process gets the PR token.

## Guard a rollout

After applying a fixed-replica Service, run `nothing guard -generation 4 web`
with the new generation. The CLI samples every two seconds. All desired copies
must be current and ready for `-observe` (default 30s) after `minReady`.
At `-timeout` (default 5m) a still unhealthy rollout triggers rollback to the
preceding spec and a nonzero exit. The leader checks the UID, generation and
status again at write time. Older servers reject the guarded write.

Use this only for reversible changes. It doesn't undo migrations, Config or
Secret edits. Watch the rollback separately. The CLI must stay running. A
failed read, changed generation, missing current status or a short healthy
observation at the deadline isn't a reason to roll back. If the write loses
its reply, check the generation before doing anything else.

## Size a Service

```sh
nothing recommend web
nothing recommend -interval 1m -count 60 -o json web > web-sizing.json
```

`recommend` watches a fixed-replica Service and suggests CPU and memory
[reservations](objects.md#resources) per replica. It only reads. Start it
before a representative load. It takes a baseline and then 20 to 1440
intervals (`-count`, default 20), waiting 5s to 5m between reads
(`-interval`, default 30s). Allow about ten minutes with the defaults.
Each read of `/v1/top` asks every ready agent. Don't run a copy for every
Service at once.

The Service and all its replicas must be stable and ready for at least two
minutes before the first reading. As with [autoscaling](#autoscale-a-service),
use one run per instance in a managed Linux cgroup v2, with synchronized
clocks. Enable memory accounting and upgrade servers and supervisors first.
A missing, zero or stale counter or memory reading, a replaced cgroup or
a change seen when the CLI rechecks the Service and its instances at the
end discards the window. Equal positive CPU counters mean idle. Reads can
lag the leader. No samples are stored in Raft.

`-o json` includes the history, starting with a memory-only baseline.
Each point has the CLI read time and the highest `memory.current` in bytes
(including page cache, not `top`'s process RSS). After the baseline it also
has the highest average CPU in millicores over that interval. The two maxima
can come from different replicas.

- CPU uses the nearest-rank 95th percentile of those interval maxima.
  Memory uses the highest reading, baseline included. Both add 25% and
  round up to whole millicores (minimum 10) or MiB.
- The report omits a suggestion above an explicit limit, CPU when p95 is
  idle, and memory if it would introduce or lower a hard cap. Check the
  notes before editing the manifest. Short bursts between readings, startup
  demand and work blocked by existing limits can all be missed. Check node
  capacity and any CPU autoscaling target before rolling out a change. A
  first reservation below 1000m reduces the default Linux CPU share.

### Size from saved readings

Save one complete `-o json` line per run. For example, run the first
command at different times of day, then the second when collection has
finished:

```sh
nothing recommend -interval 1m -count 60 -o json web >> web.jsonl
nothing recommend -history web.jsonl web
```

`-history` reads the Service, not the agents. It recomputes suggestions
from the raw readings and current limits. Each CPU interval has one vote
in the percentile, not each window. Memory includes every baseline. Gaps
between windows don't count toward elapsed time and aren't idle samples.
`-o json` gives the combined `history`, `windows` count and `interval`.
Each new baseline lacks `millicores`.

Keep each file in a trusted directory, one cluster and Service generation
per file. Reports aren't signed. Use the original lines in chronological
order, not edited JSON or merged reports. Start a new file after a rollout.
The file must be regular, not writable by group or others, at most 16 MiB.
Rotate it yourself. A bad line rejects the whole file. Windows must:

- Match the live name, UID, creation time, generation and replica count.
- Cover distinct times within the last 30 days, without overlap.
- Use the same `-interval`, with no missing readings. Don't pass `-count`
  or `-interval` with `-history`.

## Autoscale a Service

### Leader autoscaling

Add `autoscale` under `spec` on an unmanaged, stateless Service. Start
in preview. This example uses a CPU reservation, an external collector
and a higher weekday floor from 08:00 through 17:59 UTC:

```yaml
replicas: 2
resources: {cpu: 500}
autoscale:
  mode: preview
  min: 2
  max: 10
  maxGrowth: 2
  cpu: 65
  scaleDownDelay: 10m
  scaleDownWindow: 5m
  metrics:
    - {name: queue, perReplica: 20}
    - {name: rps, perReplica: 500}
    - {name: p95-ms, threshold: 200}
  schedules:
    - {min: 4, cron: '* 8-17 * * 1-5'}
```

Upgrade all servers before enabling it. Get the Service UID with
`nothing get service web -o json`. Pin it in each TLS server's config:

```yaml
autoscalers:
  - {name: web, uid: 7, max: 10, metricsFile: /run/metrics/web, apply: false}
```

Use identical pins (up to 16). Only the ready leader samples. Look for
`autoscale Service/web uid=7 replicas 2 -> 4 apply=false` in its log.
To enable writes set `apply: true` on the servers and `mode: apply` on
the Service. Both default to preview. A replacement UID or policy maximum
above the pin blocks decisions. Applying an old manifest can reset replicas;
update from the current revision. Remove the policy before using CLI
`autoscale --apply`. Don't use Git sets, previews, stable or offline
instances, volumes, roles, preemption or rollout guards. A canary pair
blocks the checked write. Use ordinary fixed Services for staged rollouts.

The Service stores the policy through Raft. Each pass waits for 2m of
stability and uses the same thresholds, membership checks and checked
write as the CLI. It waits 30s after each decision. An error, election or
restart discards the low-demand window. Growth defaults to one per decision;
removal is one at a time. Set `min` at least 1 and at least `minAvailable`,
`max` at most 1024, and start in range. Each scale-down duration is optional
and at most 7 days. Configure [Pool hourly budgets](pools.md) separately;
replica limits don't cap a cloud bill.

Choose any combination of CPU, up to 16 metrics and up to 16 schedules.
Omit `cpu` to skip cgroup sampling. Schedule-only scaling returns toward
`min` outside matching minutes. For external metrics publish the
[versioned file](#queue-depth-request-rate-latency-and-custom-metrics) on
each server in a trusted directory. Only the server pin can select a file.
Missing or stale readings block the whole decision, even a scheduled increase.

### CLI autoscaling

```sh
nothing autoscale --min 2 --max 8 --target 70 web           # preview, reads only
nothing autoscale --min 2 --max 8 --target 70 --apply web   # at most one replica
```

Each command makes one decision and exits. You can run the second on a
timer or have the CLI [repeat it](#repeat-scaling-decisions). A later
`apply` of a manifest can reset the replica count.

Use a fixed Service with a positive `resources.cpu` reservation in
millicores. Its count must already be between `--min` (default 1, at least
1) and `--max` (required). `--target` is a percentage of the reservation
(default 70, range 1 to 100), not of a node or a CPU limit. The CLI reads
`/v1/top` twice, `--sample` apart (default 5s, minimum 1s), and divides the
sum of the replicas' CPU rates by their total reservation. Above 110% of
target, it rounds up the number needed at target. `--max-growth` limits
how many it can add in one decision (positive, default 1). Below 90% of
target it removes one only if the rest can carry the load at target. It
respects both bounds and `minAvailable`.

Each replica needs a single run in a managed Linux cgroup v2. At each
sample the agent reads `usage_usec` from the instance's `cpu.stat`.
It counts workers that exited between samples. Autoscale never falls back
to the live process sum shown by `top`, which can miss that work. It stops
without a write for sidecars, ambiguous cgroup membership or older agents
or servers that don't report this counter. Use a unified cgroup v2
hierarchy. A split agent's normal upgrade leaves its supervisor running.
Plan a separate rolling supervisor restart before relying on new counters.

The rollout must be complete, the Service unchanged and all copies ready
for `--stabilize` (default 2m, positive). Service status updates restart
that wait too. `--scale-down-delay 10m` can require a longer stable
period before removing a copy, measured from the latest Service update
or replica readiness time. It doesn't track how long CPU has been low.
Keep clocks synchronized. Missing processes, stale readings,
a missing or zero counter, a reset or a replaced cgroup all stop the run
without a write. So does a change to the Service or its instances during
sampling. Two equal positive counters mean idle.

With `--apply` the CLI sends the live labels and spec with only `replicas`
changed. The leader checks the Service and sampled instances by UID and
version and rechecks rollout readiness. On a conflict, let the next run
sample again.

### Preview Pool costs

```sh
nothing autoscale --max 8 --max-growth 4 --pool-cost web
```

`--pool-cost` is read-only and can't be used with `--apply`. On a growth
recommendation the CLI tries the extra replicas on existing nodes, then
runs the [Pool controller](pools.md#shared-demand) locally twice. It shows
how many copies fit now, how many machines in flight or planned can cover
and how many copies would still wait. For each Pool, compare the next
pass without and with the change:

```text
Additional replicas: 1 fit now, 2 covered by Pools, 1 still waiting
Pool/cloud desired now 0, next pass without/with growth 0/1, estimate 0/30 milliUSD/h (budget 50)
```

Both passes include existing pending demand. The two prices use the
Pool's `hourlyBudget.machineMilliUSD` (here $0.030 per machine per hour).
Without that field the price is unknown. There's no cloud API call,
allocation, admission check or estimate of savings on scale-down.

This is one pass, not a forecast of the final group size. The CLI reads
status, Nodes, Pools, Jobs, Instances and Services separately and checks
that the sampled Service and replicas still match by UID and version.
Other work can change, and the CLI can't check the leader's heartbeat
or worker credentials. It uses the recorded placement failures of other
workloads rather than rescheduling them. Growth estimates require a
non-`stable` Service on ready, non-draining nodes. The simulation allows
up to 256 extra replicas and a packing queue of 4096 including those
extras, pending Jobs and the full desired counts of unplaced Services.

### Repeat scaling decisions

```sh
nothing autoscale --max 8 --interval 1m --scale-down-window 10m web
nothing autoscale --max 8 --interval 1m --scale-down-window 10m --apply web
```

Use the cluster token and verified HTTPS addresses. Preview first, then
run one writer per Service. The CLI checks immediately, waits `--interval`
(10s to 24h) after each decision and reads fresh state for the next. It
waits through a rollout or stabilization. An error, including a sample
failure, a checked write conflict or a different Service UID, stops the
loop. Review the live state before restarting. Scaling stops with the CLI.

With `--interval`, an optional positive `--scale-down-window` requires
consecutive decisions to agree on removing a copy for at least that long.
The first eligible decision starts the clock, after `--scale-down-delay`
if set. This measures sampled demand, not traffic between samples. A hold,
growth, a change of Service or replica version or membership, or more than
10s of extra time beyond the interval and sample restarts the window. So
does a removal, even in preview. Nothing saves the window on exit. Growth
never waits for this window.

### Scheduled minimums

```sh
nothing autoscale --min 2 --max 10 --max-growth 2 --scale-down-delay 10m \
  --scheduled-min '6=* 8-17 * * 1-5' web
```

This previews a floor of six on weekdays from 08:00 to 18:00 UTC. From
two replicas it can add two at a time. Allow for the interval, startup and
stabilization when choosing when to start. Outside that window the floor
returns to two, not a forced scale-down. Each `--scheduled-min` is
`N=CRON` with `N` between the base bounds. The largest floor matching the
UTC minute at decision time wins. Use `*` for the minute to cover every
minute of an hour. Missed minutes aren't replayed. CPU and readiness checks
still apply.

### Queue depth, request rate, latency and custom metrics

```sh
nothing autoscale --max 10 --max-growth 3 --metrics web.metrics \
  --per-replica queue=20 --per-replica rps=500 --threshold p95-ms=200 web
```

Use a trusted local collector. Publish one complete text file by atomic
rename. No collector runs inside `nothing`. Example `web.metrics`:

```text
Service/web 7 11 2026-03-02T12:00:00Z
queue 81
rps 750
p95-ms 255.5
```

The first line is the Service reference, `uid` and `version` from
`nothing get service web -o json`, then the RFC3339 measurement time.
Use the oldest reading's time, not when the file was written. Supply
one `name value` per line with a final newline, up to 64 KiB. Names are
lower-case DNS labels. Values are nonnegative decimals without exponents;
targets must be positive. Keep a separate file for each cluster and Service.

The CLI reads the file after the second CPU sample. A missing configured
reading, duplicate name, malformed file or mismatched Service stops the run
without a write. The readings must be no older than 10s at decision time,
not in the future and not before the last update or most recent readiness.

- `--per-replica` divides a total among replicas and uses the same 90% and
  110% rules as CPU. From two copies the example queue calls for five.
- `--threshold` compares a gauge directly. Above 110% of target it asks for
  one more replica. At or above 90% it prevents removal. Use it for latency
  when more replicas can help but doubling them won't halve the reading.

Both flags repeat with different names. The largest recommendation wins,
including CPU and any scheduled floor. `--max-growth` and `--max` still
limit additions. Only add `--apply` after checking the preview. A Service
change can cause [Pool growth](pools.md#growth-limits).

## Fleet upgrades

Use the cluster token over HTTPS. With [fleet mode](cluster.md#upgrade-idle-supervisors-in-sequence)
already enabled, preview a single-use maintenance Job:

```sh
nothing upgrade -version v2 -job supervisors-v2 -voters 3 -node worker-a -node worker-b
```

Review the JSON, then repeat with `-apply` to create it. Both calls require
the name to be unused. The preview checks the spec, not live readiness.
`-window` defaults to `2h` from creation. Give the exact voter count (at
least three). The first `-node` is the canary. After it, followers come
before the leader. The CLI can disconnect once the Job is created.

Check the Job's `status.message` and `status.maintenance` for progress.
All named nodes must be schedulable, support exec and report the target
control and installed versions to the leader. The usual [maintenance
checks](objects.md#rolling-maintenance) apply. `restart` waits for the
current supervisor to be idle or already at target. `settle` requires a
later heartbeat and at least one minute or the heartbeat TTL, whichever
is longer. A new leader resumes the same target and restarts that wait.
A completed node reverting to another version blocks the next exit.
Cancellation stops new authorizations, not one already issued. Leave the
Job in place through the window: deleting it discards the reservation.
Verify the result with `nothing upgrade status -target v2` and the same
`-node` list.
## Upgrade status

With the cluster token, `nothing upgrade status` without `-target` reads
the Node list once. It doesn't install, drain or restart anything.
`CONTROL`, `SUPERVISOR` and `INSTALLED` are the last reported versions.
`-` means unknown. `versions match` compares
labels on one ready node, not checksums, cluster health or a desired tag.
`IDLE UPGRADE` is the split supervisor's last [idle upgrade](cluster.md#upgrade-an-idle-supervisor)
check. With automatic upgrades off it reports `manual`, or `handoff` when
[manual handoff](cluster.md#hand-off-running-services) is configured.
That doesn't mean the running process qualifies for handoff. With
[`-fallback`](cluster.md#keep-the-previous-supervisor-through-handoff),
the replacement or the previous supervisor after takeover reports `manual`:
there's no second handoff until a drained restart.
[One-shot crash recovery](cluster.md#survive-one-supervisor-crash) with
`nothing agent -part supervisor -rescue SERVICE` reports `manual`, not
`handoff`. With the cluster token, `RESCUE` appears when any selected
node reports a checkpoint state (`rescue` in JSON). The upgrade observer
can't see it. Check the supervisor journal for the PID and any deferral.
The rescue state doesn't affect the `-target` version check.

Older nodes and standalone agents don't report that field. With
[supervisor slots](cluster.md#try-a-supervisor-once), `INSTALLED` refers
to the executing slot, not the launcher or a staged candidate. Check the
unit journal and the slot directory for the result of a trial. To bound
startup checks, use `-slot-notify` with `-slots DIR` and a `Type=notify`
supervisor unit. This doesn't change fleet upgrades.

For a supervisor still on the old version, `STATUS` explains the wait.
For unfinished or lost assignments, check the node's instances, including
`every` Services. `waiting: cannot confirm empty node cgroup` means
[the cgroup check](cluster.md#check-for-leftover-processes) found processes
or couldn't read a reliable result. `waiting: ingress or TCP traffic`
(`idleUpgrade: traffic`) means a request, stream, local TCP connection or
pending dial blocked the restart. Move traffic off the node and let clients
finish. `waiting: cluster check` means the initial local checks passed,
not that the leader authorized a restart. Check
quorum, maintenance and server versions. Reports can lag, especially
during a partition.

`nothing upgrade status -o json` returns an array sorted by `node`, with
`control`, `supervisor`, `installed`, `idleUpgrade` and `status`. Unknown
versions and absent checks are empty strings. A successful read exits 0
even when some nodes are waiting.

To check the release after a rollout, name the expected version:

```sh
nothing upgrade status -target v0.3.2 -node worker-a -node worker-b -o json
```

`-target` checks all registered Nodes unless you name the ones to check
with `-node`. Name them when a removed Node should fail the check. Use the
exact version label, including any Git suffix, not a range. The report adds
`TARGET` in text or `target` and `atTarget` in JSON. The command prints the
report and exits nonzero for an empty fleet, a missing Node or any selected
Node that isn't ready, lacks a fresh heartbeat or doesn't report the target
for all three versions. A match doesn't verify the binaries, workloads or
whether a restart is safe.

The check asks the leader to confirm quorum. It needs a heartbeat for the
current Node revision in this leader's term, within the heartbeat timeout.
After an election, a cordon or a worker key rotation, wait for the agent to
report again. An older server without the [upgrade endpoint](api.md) fails
the check rather than falling back to the ordinary Node list.

With an [`upgrade/status` observer](#delegate-read-access), even the
summary uses the leader and requires quorum. It shows `waiting: fresh
heartbeat` for a ready Node without a current report. The grant covers
all Nodes. `-node` filters the report locally, not the permission.

## Doctor

`nothing doctor` checks the cluster without changing it. It reads Raft
status, nodes, services, jobs and instances. The reads can span changes.
A rollout or a restart in progress can show up on one check and clear on
the next.

- `quorum`: the answering server must report a leader in the voting set.
  A majority of voters must each match one ready node by address. Learners
  don't count, nor does a node reporting `supervisor-only`. This estimates
  quorum from heartbeats, not a test write or a probe of each server.
- `readiness`: a node isn't ready, reports `supervisor-only`, a voter has
  no unique ready match or the answering server hasn't caught up.
- `version`: control versions differ across nodes, or a node's control,
  supervisor and installed versions disagree. Missing versions are unknown,
  not mismatches. See `nothing get nodes` for the versions.
- `rescue`: a [one-shot supervisor](cluster.md#survive-one-supervisor-crash)
  reports `waiting`, `deferred` or `consumed`. A recent send isn't proof
  that takeover will work. Older agents don't report rescue state.
- `unplaced`: the scheduler couldn't place a service copy or job.
- `rollout`: service status is for another generation or the running,
  updated and ready counts don't all match the target. For `every`, the
  target counts ready matching nodes that aren't cordoned or draining.
- `workload`: a job failed or a wanted instance isn't ready. A failed job
  counts while it's retained. Finished tries don't count separately.
- `backup` (opt-in): the [last reported backup drill](#monitor-a-backup-drill)
  is unavailable, invalid, too old or over its time budget. An unreadable
  local report is a finding, not a reason to skip cluster checks.
- `canary` (opt-in): a staged Route rolled back, has inactive status,
  lost a pinned Service revision or missed its progress deadline.
- `role` (opt-in): a [role count](#check-role-counts) differs from the
  expected number, has unconfirmed claims or lacks a configured probe.
- `dns` (opt-in): a [single-holder role](#check-role-dns) has no clear
  holder, or an answer is missing, ambiguous or different from its node IP.

Exit 0 means no findings. Exit 1 with a report means findings. A failed
cluster read exits 1 with an error on stderr and no partial report on stdout.
`nothing doctor -o json` writes one object with `ok`, `readyVoters`,
`voters`, `quorum` (the majority needed), `readyNodes`, `nodes` and
`findings`. Each finding has `check` (above), `object` (`Kind/name`,
`Raft` or `cluster`) and `detail`. `findings` is `[]` when healthy.
Neither format prints specs, status messages or job output.

`nothing doctor --canaries` also reads Routes. It counts Routes with
`canarySteps`, including rolled-back plans, and shows how many report
promotion or a pending approval (`canaries.staged`, `promoted` and
`awaiting` in JSON). Fixed splits don't count. A normal wait for readiness,
traffic or approval isn't itself a finding. Missing `caught_up` is a
readiness finding with this option.

For active plans, including promoted ones, `doctor` checks both Service
UIDs and generations. For unfinished timed plans it flags a missing or
elapsed deadline using the CLI clock. The weight is the committed target,
not observed traffic. Reads can span a change and a recorded approval offer
may have expired. Use [`canary check`](#check-a-canary) to confirm a specific
promotion with the leader.

`nothing doctor --failure-domain rack` also checks the immediate loss of
any one rack. Give one node label key, not a value. `name` checks any one
node. The report counts distinct nonempty values on ready nodes and
Services checked (`domainCheck.domains` and `domainCheck.services` in
JSON). It doesn't print label values. Missing `caught_up` is a readiness
finding with this option.

- `failure-domain` flags a ready node missing the label, a loss that
  would leave fewer voters than quorum or a Service with fewer than
  `minAvailable` ready copies left (at least one, even without a budget).
  Each finding gives the worst count for that object. Different racks can
  be worst for different Services. `every` and scaled-to-zero Services
  are skipped. A singleton can't pass this check.
- A copy must be wanted, running and ready for `rollout.minReady` on a
  ready node. As with disruption budgets, stable ordinals beyond the
  target don't count. Nodes without a value and those at risk from an
  ongoing maintenance update or reboot don't count as survivors, even
  for Raft. The check uses the CLI clock and the same reads as `doctor`.

This doesn't predict recovery or test application-level quorum. Use
`nothing resilience --lose-domain rack=a` to try placing replacements
for a particular loss. Both checks are also in the
[web simulator](web.md#simulate-node-loss).

### Check role counts

```sh
nothing doctor --role-count primary.pg=1 --role-count streaming.pg=2
nothing explain service pg
```

Use `--role-count ROLE.SERVICE=N` once per role, without a DNS suffix.
`N` is exact. Zero still requires a configured role. For example, define
`streaming` on Service `pg` with an HTTP probe that passes only on a
streaming replica. `doctor` reads reported probe results. It doesn't
query the database, measure replication lag or look up DNS.

Only wanted, running, ready Instances claiming the role count. Two on
one node count twice. A claim is unconfirmed if its node is missing, not
ready or running only the supervisor, the Instance predates the Service,
or its probe differs from the current definition. Any unconfirmed claim
fails the check, even when enough other Instances report the role. A
successful check doesn't fence a former primary or prove a fresh probe.

`doctor -o json` adds `roles` in flag order with `service`, `role`,
`defined`, `expected`, `ready` and `unconfirmed`. `explain service` and
[Explain placement](web.md) show counts for all configured roles without
setting expectations.

### Check role DNS

```sh
nothing doctor --dns-role primary.pg.nothing \
  -resolver 10.0.0.53:53 -resolver 10.0.0.54:53 -o json
```

Give one `ROLE.SERVICE.ZONE` and one to eight different recursive
resolvers. Use `-authority IP:PORT` if the agent isn't on `127.0.0.1:5354`.
The CLI queries the agent, each resolver in order, then the agent again,
using the same TCP probes as [`dns-check`](network.md#dns). No DNS check
runs by default.

The expected address comes from the cluster, not DNS. The answering server
must report `caught_up: true`, the Service must define the role and the
[role holder](network.md#single-holder-roles) must be unambiguous and on a
ready node with an IP. The claim must also pass the [role count checks](#check-role-counts)
for one holder, even without `--role-count`. For example, a claim from a
previous Service or an outdated probe can't establish the expected IP.
Otherwise `doctor` reports a finding without sending DNS queries. Two
instances claiming the same role on one IP still fail.

The report shows the name, number of configured resolvers and number that
returned just the expected address (`dns.name`, `dns.resolvers` and
`dns.matched`). Findings identify resolvers by position, starting at 1.
Even if every resolver matches, a failed or mismatched authority read is a
finding. For addresses and lookup errors use `dns-check` instead. The reads
can straddle a role change. A match doesn't prove that the reported role
is current or that the previous primary stopped accepting writes.

## Placement and dependencies

```sh
nothing why-pending
nothing explain service web
nothing explain job build
nothing explain instance web-7f3a1
nothing capacity -o json
nothing dependencies service web
```

These read-only commands accept `-o json`. They check that the answering
server reports `caught_up` before reading the objects. Reads can span
changes. A read failure exits nonzero without a partial report. A wait or
rejection isn't an error. Use `doctor` for a health check with an exit code.

- `why-pending` lists reported placement and startup waits, including
  pending retries, changes awaiting controller status and stable instances
  waiting to restart in place. A Job can still say `running` during retry
  backoff. Once the next try is assigned, look for the Instance's startup
  wait instead. The report omits command output and status messages.
  Check `doctor` for running but unready copies.
- `explain service` and `explain job` use this CLI's scheduler to try one
  more copy against current claims. Rank 1 would win among those offers.
  The CLI can't check the leader's [worker keys](cluster.md#expiring-worker-credentials)
  or prove which key a worker used for its last heartbeat. For workspace
  blockers, compare the Run's name and UID with the node's `workspaceRun`.
  A `dedicatedWorker` Run needs its own [worker claim](#provision-a-disposable-worker).
  A matching reservation alone doesn't verify the grant. If the spec sets
  [Service affinity](objects.md#placement), each ranked node shows whether
  it meets that preference. A rejected node shows
  the first blocker and a hint, including any CPU, memory, disk or IOPS shortfall.
  Clearing one blocker can reveal another. This isn't a record of a past
  decision or a prediction of rollout, retry or queue order. `every` checks
  hosts separately without ranking them; existing assignments include stops
  still in progress. Maintenance jobs use their own checks instead.
- `explain instance` shows the assignment, node health, owner generation
  and restarts. A stable ordinal waits for its node, even if a new ordinal
  could fit elsewhere.
- `capacity` shows reservations, not measured usage: millicores and memory
  in MiB (`?` or JSON zero means unknown), disk in MiB and IOPS (zero means
  none offered), free ports in the scheduler's dynamic range and maintenance
  reservations against ordinary jobs. Stopping instances still hold resources. Stable
  ordinals keep their claims even on a missing node. The CLI uses its local
  clock for maintenance expiry. Free ports aren't a check of OS listeners.
  `PRESSURE` shows the [last reported conditions](objects.md#node-pressure),
  not raw utilization. `explain` and `resilience` use those same reports
  and [storage offers](objects.md#resources).
  After an election the leader also waits for a new heartbeat, which these
  commands can't see.
- `dependencies service` lists Secret and Config names from template
  references, volume names, and Routes pointing to the service as primary
  or canary. It doesn't read those Secrets or Configs, check their keys,
  or infer dependencies from application traffic.

## Resilience

`nothing resilience` tests losing each node in turn.
`nothing resilience --lose node1,node2` tests losing both together.
`--lose-domain rack=east` tests all nodes with that label together. A
missing domain is an error. `--all-pairs` tests each distinct pair in
name order (2 to 128 nodes). Use only one loss selector.
It only reads Raft status, nodes, services and instances, once each.
Those reads can span changes.

`voters` counts Raft peers whose address still matches a ready node, out
of all voters. Learners don't vote. A `supervisor-only` node doesn't count
as a ready voter. `quorum` is the majority needed for
writes. This estimates availability from node readiness, not a Raft probe.
Without quorum even replacements that fit can't be scheduled.

`singletons` lists services configured for one replica. Each scenario
shows lost local volumes by name and the services that lose live instances.
`ready` counts ready copies left before replacements. `volumes` names the
lost mounts as `node/volume`: a volume of the same name elsewhere doesn't
move the data. `fits` lists a node per replacement. `unplaced` gives the
shortfall and why. Stable ordinals wait for their node. An `every` service
doesn't need another copy elsewhere.

The test places only the lost copies still needed, in [Service priority
order](objects.md#placement) with ties by name. It uses the scheduler's
rules and reservations, not measured load. It assumes no new nodes,
rollouts or job starts and doesn't predict startup or health.

Add `--fail` for a preflight. After printing all scenarios it exits 1 if
any would lose quorum, leave an affected service without a ready copy,
fall below `minAvailable`, lose a mounted volume or leave a replica unplaced.
`--require-quorum` gates only on voter count, for control upgrades where
workloads stay up.

The simulator tries [recovery nodes](objects.md#recovery-nodes) after
ordinary nodes for lost replicas. `capacity` marks them `recovery only`.
They don't count toward spare percentages, even when empty.

`nothing resilience --lose-domain rack=east --minimum-spare 20%` requires
at least 20% of both CPU and memory to remain unreserved after placing
replacements. To check storage offers too, set separate minimums:

```sh
nothing resilience --lose-domain rack=east --minimum-spare 20% \
  --minimum-spare-disk 15% --minimum-spare-iops 10%
```

Use any combination. Give each flag once with a whole percent from 1%
to 100%. The check sums free capacity across ready nodes that aren't
cordoned or draining, divides by their combined reported capacity and
rounds down. An overcommitted node contributes zero free capacity for
that resource. Storage is opt-in per node: nodes offering no disk or no
IOPS contribute nothing to that total. If no remaining node offers a
requested resource, the check fails. These are reservations, not measured
usage, free filesystem space or a guarantee that any one workload fits.

Each spare check fails even without `--fail` if a requested percentage
falls short, a scenario loses quorum or leaves replacements unplaced, no
schedulable node remains, or a remaining schedulable node doesn't report
both CPU and memory totals. All require Raft catch-up status. Combine
with `--fail` to check ready copies and mounts too. Without a check the
findings are informational.

## Snapshots

`nothing snapshot save` encrypts a Raft checkpoint of up to 128 MiB. Use
the same version of `nothing` as the server. The reported Raft index is
the recovery point. Both modes back up replicated state, not volumes,
agent files or workload data on disk.

- `-online` uses the CLI's normal server addresses, CA and token (cluster
  or [backup](#scheduled-backups)). Use HTTPS URLs including the leader.
  Followers don't forward this request and the CLI won't follow redirects.
  The leader commits a no-op with a quorum, then captures the applied state
  and membership at one index. The checkpoint travels over TLS. The CLI
  validates and encrypts it in memory. The backup key stays local.
- `-in snapshot.json` is offline. Copy `raft/snapshot.json` from a stopped
  server's `dataDir` to a private offline workspace. The file must already
  exist (Raft normally compacts after 4096 applied entries) and can be older
  than the last committed write. The log doesn't say which later entries
  committed, so `save` never replays it or forces compaction.

Generate a separate key once, in a private directory. Use 32 random binary
bytes, mode `0600`, not a password, hex string or cluster token. The CLI
can't tell how the key was generated. Keep it apart from the backup.
Keep the original cluster token separately too: values sealed by the
server still need it.

```sh
(umask 077; set -C; openssl rand 32 > recovery.key)
nothing snapshot save -online -key-file recovery.key -out backup.enc
# Or, offline:
# nothing snapshot save -key-file recovery.key -in snapshot.json -out backup.enc
nothing snapshot verify -key-file recovery.key -in backup.enc
nothing snapshot restore -key-file recovery.key -in backup.enc -isolated -dir drill
```

`save` validates the checkpoint and encrypts it with AES-256-GCM and a
fresh random nonce. `verify` authenticates it and checks that the store
can load and reproduce the snapshot in memory. It can't establish the
source file's provenance or freshness. Use regular input files, not
symlinks, and trusted output directories on a filesystem with hard links.
Neither the archive nor the restore directory may already exist.

`restore` requires `-isolated`. It verifies first, then writes only
`drill/store-export.json` (mode `0600` in a new `0700` directory). Treat
this plaintext export as sensitive: it includes objects, KV data and
leases. Keep it outside all agent directories. It is for offline recovery
and inspection only, not a bootable Raft directory or an `apply` manifest.
The command never starts a server, changes membership or restores into a
running cluster.

### Scheduled backups

Run this on a trusted backup host outside the cluster. It needs the
archive key and permission to export the whole store, not permission to
change objects or reveal Secrets. Make a separate export credential there:

```sh
umask 077
nothing snapshot credential -out backup.token -ttl 168h > backup.keys
```

This creates a new `0600` token file and prints one grant: the SHA-256
digest and a UTC expiry like `2030-01-02T15:04:05Z`. `-ttl` accepts `1m`
to `720h`. Only the server file sets the expiry. Keep clocks synchronized.

Install `backup.keys`, not the token, in a protected directory on every
server. Set `backupKeysFile` to its path (`BACKUP_KEYS_FILE` with zgap).
Use TLS without `tls.plain`. Roll out this config one server at a time,
keeping quorum. The file must be private, regular and at most 1 MiB,
with one unique digest and expiry per line. An empty file grants nothing.
A missing or invalid file prevents startup or disables all file grants
at runtime.

To rotate, add the new grant alongside the old one on every server,
replace the token on the backup host, verify a backup, then remove the
old line everywhere. Replace files by atomic rename. Grant changes don't
need a restart. They can't stop a download already streaming.

Without `-ttl`, `credential` prints a static `backupTokenSHA256` config
line instead (`BACKUP_TOKEN_SHA256` with zgap). Don't combine it with
`backupKeysFile`. It never expires. To rotate or revoke it, replace or
remove the digest and restart the control process on every server.
Both kinds of grant are independent of the cluster token. Protect them
like the data: only Secret values are sealed inside the checkpoint.

Use a dedicated private directory per cluster and archive key. Don't reuse
it for a replacement cluster. Use a trusted local filesystem with hard
links, directory locks and space for the retained copies plus one more.
`-drill` is required: each run also writes temporary plaintext for three
voters. Set `TMPDIR` to a private directory on encrypted storage. See
[isolated recovery](#isolated-recovery) for cleanup after a crash.

```sh
mkdir -m 700 archives scratch
export TMPDIR="$PWD/scratch" NOTHING_CACERT=ca.pem
export NOTHING_ADDR=https://10.0.0.11:4650,https://10.0.0.12:4650,https://10.0.0.13:4650
nothing snapshot backup -online -drill -token-file backup.token \
  -key-file recovery.key -dir archives -keep 24 -every 1h
```

- `backup` ignores agent config and `NOTHING_TOKEN`. It reads the private
  token and key files on each run. Use only trusted HTTPS servers in
  `NOTHING_ADDR` and include the leader.
- Run once by omitting `-every`, or run now and wait that long after each
  success (at least `1m`). Supervise the process: a failure, including a
  competing writer, exits nonzero. Allow time for verification as well as
  the interval when setting a recovery point target.
- Each run authenticates and verifies the retained archives before export.
  The Raft index must advance. Before publishing, the CLI syncs the new
  encrypted file, reopens it, compares it to the download and runs the
  isolated drill. A failed drill leaves the previous backups in place.
- Only after publication does the CLI remove older files by Raft index,
  leaving the newest `-keep` copies (at least one). It manages names like
  `nothing-auto-00000000000000000008-20260101T120000Z.enc`. Don't rename
  archives or put anything else under that naming scheme. A damaged or
  mismatched archive stops the next run. Investigate it separately.
- The report includes the gap between request starts and the time for the
  isolated drill. With `-o json` each completed backup prints one line
  with the [recovery report](#isolated-recovery) and a `backup` object:
  `archive`, `started`, `timeAuthenticated`, `gapSeconds` (null on the
  first run), `kept` and `pruned`. Keep independent offsite copies and
  the original cluster token for recovery. This command doesn't upload
  backups.

Check the recovery point offline, for example from a monitor:

```sh
nothing snapshot status -dir archives -key-file recovery.key -max-age 90m -o json
```

`status` verifies all managed archives without running the drill again.
It prints the count, latest index, request start and age. A positive
`-max-age` makes a stale result exit nonzero after printing. An empty
set, invalid archive or future latest timestamp also fails. Retry if a
concurrent prune removes a file during the check. The index comes from
the authenticated checkpoint. By default, `backup` writes v1 archives:
the UTC request start used for age comes only from the filename. A rename
can change it.

To authenticate the time, upgrade the backup, monitoring and recovery
CLIs first. Older versions can't read v2. Then use:

```sh
nothing snapshot backup -online -drill -token-file backup.token \
  -key-file recovery.key -dir archives -keep 24 -authenticate-time
nothing snapshot status -dir archives -key-file recovery.key \
  -require-authenticated-time -max-age 90m -o json
```

`-authenticate-time` writes v2 archives. The backup host's UTC request
start, rounded down to the second, is visible in the header and covered
by the same authentication tag as the checkpoint. `backup` and `status`
reject managed v2 archives whose filenames disagree with that time.
Keep `-authenticate-time` on subsequent runs, including `-every`: a
writer won't follow a v2 backup with a v1 backup. Older v1 points can
age out under normal retention. `save` still writes v1. Both formats
can be verified, drilled and recovered by file regardless of its name.

`status -require-authenticated-time` fails without a report if the
highest-index archive is v1. Otherwise `status` reports the time source
(`timeAuthenticated` in JSON) for that archive. Use `-max-age` to set
the age limit. This checks the backup host's time against the monitor's
clock, not a server timestamp. It can't detect missing newer backups,
a bad clock or a dishonest archive key holder.

### Monitor a backup drill

`doctor` and the [operator UI](web.md#backup-drill-report) can read the
last successful `snapshot backup` report without the archive key, backup
token or archive directory. Publish one unmodified line of JSON from the
same CLI version. Use a separate, trusted directory per cluster. For
example, run this from a timer on the backup host with `TMPDIR` and the
cluster address and CA set as [above](#scheduled-backups):

```sh
set -eu
umask 077
report=/srv/monitor/last-backup.json
tmp=$(mktemp "$report.XXXXXX")
trap 'rm -f "$tmp"' EXIT
nothing snapshot backup -online -drill -token-file backup.token \
  -key-file recovery.key -dir archives -keep 24 -authenticate-time -o json >"$tmp"
chmod 0640 "$tmp"
mv -f "$tmp" "$report"
```

Give the reader group access to the report only. Use a regular file, not
any symlink, at most 16 KiB, mode 0600 or 0640. Protect the directory and
any transfer from writes by readers or workloads. Replace the file by
rename only on success. With `-every`, publish each complete output line
separately, not the whole stream. Neither `snapshot status` nor a
standalone drill produces this record.

```sh
nothing doctor -backup-report /srv/monitor/last-backup.json \
  -backup-max-age 90m -drill-max-duration 10s -o json
```

Supply an absolute path and positive age limit together. The optional
positive drill budget checks isolated recovery time, not download or
workload startup. A valid report adds `backup` to JSON: `index` (decimal
string), `started`, `kept`, `ageSeconds`, `maxAgeSeconds`, `drillSeconds`
and, if set, `maxDrillSeconds`. Age runs from the backup host's request
start, not the file modification time. A future start fails the check.

This is a trusted, unsigned report. `-authenticate-time` covers the time
in the archive, not this file. The reader can't detect the wrong cluster,
a missing archive or a newer failed run while the last success is fresh.
Monitor the writer too. Keep verifying the archives with `snapshot status`.

To check replacement membership and Secret recovery as well, run the
[replacement drill](#isolated-recovery) on a separate offline host with a
v2 archive. Publish its successful `-o json` line in a second file with
the same protections. Transfer only that report to the monitor, never
the token files. The backup writer doesn't need either cluster token.

```sh
nothing doctor -backup-report /srv/monitor/last-backup.json -backup-max-age 90m \
  -replacement-report /srv/monitor/last-replacement.json -replacement-max-age 48h \
  -drill-max-duration 10s
```

The replacement check requires at least one Secret to have been resealed.
Authenticating a signer and then omitting it doesn't test the new token.
It measures age from the tested archive's authenticated request time, not
when the drill ran. The drill can test an older point, but neither its index
nor its timestamp may exceed the reported backup's. Equal indexes require
equal times. These checks can't establish that two reports came from the
same cluster. The duration limit applies to each drill separately.
`backup.replacement` in JSON gives the tested `index`, `started`,
`ageSeconds`, `maxAgeSeconds`, `drillSeconds`, `voters` and `secretsResealed`.
Reports that tested the final seed also give `seedBootSeconds`, part of
`drillSeconds`. Upgrade `doctor` and `web` before the replacement drill
writer. Older readers reject the new fields. New readers accept older
reports without claiming a seed boot.
A missing or invalid replacement report adds a finding without hiding a
valid backup report.

### Isolated recovery

To test a backup without contacting a cluster:

```sh
nothing snapshot drill -isolated -in backup.enc -key-file recovery.key \
  -max-duration 10s -o json
```

By default `drill` restores three temporary voters from the authenticated
store. They communicate in memory, elect a leader, commit an empty batch
and compare all three stores byte for byte. Neither `drill` nor `recover`
starts an agent, listens on a socket, dials peers or runs controllers.
Both write sensitive plaintext under the system temporary directory,
then remove it.
Use a private, encrypted disk with room for a copy per voter. Check for
`nothing-recovery-*` directories after a crash. The report gives the
source index, counts and time spent on isolated recovery, not backup age
or total time to restore service. The default drill doesn't test Secret
decryption. No drill tests TLS, volumes or whether services can start.

`-max-duration` is a budget for `drill` only, not a timeout. Zero or
omitted means no limit. An over-budget drill still finishes and prints
its report, then exits nonzero. A failed verification exits nonzero
without a report. For backup age use `status -max-age` instead.

To rehearse a replacement, use a trusted offline machine and private
files. Use the original cluster token, not a backup credential. Generate a
fresh token for the rehearsal and discard it afterwards. Don't give the
scheduled backup job either cluster token.

```sh
(umask 077; set -C; nothing token > trial.token)
nothing snapshot drill -replacement -isolated -in backup.enc -key-file recovery.key \
  -old-token-file original.token -new-token-file trial.token \
  -peer 10.0.0.21:4650 -peer 10.0.0.22:4650 -peer 10.0.0.23:4650 -o json
```

For a trial without token files, replace both token flags with `-trial-stdin`
and pipe the original token from a trusted secret manager (4096 bytes maximum).
The drill generates a disposable replacement in memory. `recover` doesn't
accept this option. Temporary voter storage still needs an encrypted disk.

`-replacement` checks the tokens and three or five voter addresses
as `recover` does. It commits the recovery changes on the temporary voters,
including Secret resealing and status resets. If the archive contains Pools,
add `-omit-pools` to remove them from the copy. Use `-omit-cluster-ca` to
rehearse leaving the old signer out too. A pass without Secrets can't
confirm the original token.

The drill shuts down the first voters and boots fresh temporary voters
from the final replacement checkpoint. Each must load that exact store
and membership. They elect a leader, commit an empty batch and compare
stores again. The drill doesn't accept `-dir`, publish a seed, contact the
addresses or change the archive. The ordinary scheduled drill and `recover`
don't run this second election.

`drill` and `recover` accept `-o json` for the same report as `backup`:

- `sourceIndex` is the checkpoint's Raft index. `recoveredIndex` includes
  the isolated write, not newer data from the source. In a replacement drill,
  `seedBootIndex` is the later index after the empty test write. It isn't
  part of the replacement seed. `voters`, `objects`,
  `keys` and `leases` count the recovered state.
- `seedWritten` is true only for `recover`. Only `drill -replacement` adds
  `replacementDrill: true` and, for a v2 archive, `archiveStarted` from
  the authenticated header. `secretsTested` is true only if at least one
  Secret was resealed and checked. `actions` counts the changes to the
  copy, including Route resets. `actions.clusterCAOmitted` is present and
  true only if the signer was removed. `excluded` lists what the drill
  doesn't cover.
- `isolatedSeconds` starts after archive reading, authentication and initial
  validation. `phaseSeconds` breaks out preparation, voter restore,
  election, replication and comparison, final verification and seed writing.
  For `drill -replacement`, `phaseSeconds.seedBoot` covers the second set of
  voters from seed creation through replication, comparison and cleanup.
  Cleanup also counts toward the total. `overBudget` compares the total
  against `limitSeconds` when set.

Use `recover` only for a replacement cluster, not to repair a single
member. It writes a bootable Raft directory. Work offline, outside any
agent's data directory, with a trusted backup and private files. Keep
the original cluster and all its workers stopped or isolated from the
replacement, its clients, external services and storage. `-isolated` is
your acknowledgement, not a network or storage fence.

```sh
(umask 077; set -C; nothing token > new.token)
nothing snapshot recover -isolated -in backup.enc -key-file recovery.key \
  -old-token-file original.token -new-token-file new.token -dir seed \
  -peer 10.0.0.21:4650 -peer 10.0.0.22:4650 -peer 10.0.0.23:4650
```

- Use three or five distinct new IPs with ports, in canonical form. The
  original voters, votes, term and log tail are not imported. The CLI
  can't check that these addresses are unused. Use a new, clean path for
  `-dir`, without `.` or `..` components. Discard partial output on error.
- The temporary voters commit one recovery batch. It reseals each retained
  Secret under the fresh token, advancing its generation. Without Secrets there's
  no way to authenticate the old token. This doesn't rotate credentials
  inside Secrets, Configs, KV data or workload specs.
- By default the original [certificate signer](tls.md) is resealed too.
  When changing CAs, use `-omit-cluster-ca` to authenticate but leave out
  the entire `Secret/cluster-ca`. This only affects the copy. It doesn't
  revoke certificates, change trust roots or find keys stored elsewhere.
  Review workloads that reference that Secret. Provision fresh TLS files
  separately and leave automatic renewal off until the new signer is in
  place. Without a signer the replacement can't issue certificates.
- Recovery clears Node statuses and pending Service replacement counts,
  disables [staged canaries](network.md#stage-a-canary),
  marks unfinished and lost Instances stopped in the copy, and cancels
  unfinished maintenance Jobs. Fixed splits and stable
  node bindings remain. If the backup has Pools, recovery refuses unless
  you add `-omit-pools`. This leaves all Pools out of the seed so a new
  leader can't replay cloud operations. Review and reapply them separately.
- Copy the **same unopened seed** to `dataDir/raft` on each new server,
  with no other Raft or agent files. Don't run `recover` once per server:
  the generated ciphertext and timestamps would differ. Protect the
  directory (`0700`) and both files (`0600`); only Secrets are resealed.
  Configure `server: true`, each `advertise` matching its `-peer`, the
  same replacement `servers` list, new token and fresh TLS credentials.
- Before starting anything, restore volumes and external data separately.
  Review bindings, credentials, leases and pending work. Use new clients
  and discard cached watches: the restored index can precede a client's
  last read. Starting agents enables normal reconciliation, including
  retries, schedules and workflows. It can repeat external side effects.
  Verify `nothing raft` on every new voter and `nothing doctor` before
  reconnecting clients. Never rejoin a machine with its old data directory.
