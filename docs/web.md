# Operator UI

`nothing web` serves a private dashboard over a Unix socket. It uses the
same cluster addresses, CA and token as the [CLI](cli.md). It doesn't
change the agent or add a port to the cluster.

## Install behind a private sign-in

Access is cluster root. Run the command in a service manager with a
private runtime directory, owned by the UI user and accessible only to
its dedicated proxy group (0750). Use that group as the process's primary
group. Start with umask 0077. The socket is 0660. Don't run other sites
or untrusted commands under either identity.

```sh
nothing web -socket /run/operator/ui.sock -origin https://ops.example.com \
  -metrics https://metrics.example.com/prometheus
```

Use a trusted HTTPS proxy on a private network. Authenticate every
request including assets and log streams. Strip a prefix such as
`/nothing/` down to `/`, keeping a trailing slash on the page URL. Pass
the browser's exact `Origin` and `Content-Type` through for all POSTs. Never
forward session cookies or authentication headers to the socket. Don't
cache responses or buffer streams. Allow up to 15 minutes for a tail,
shortened to the remaining session lifetime. The origin check on JSON
POSTs is not a login. Don't serve other untrusted content on the origin.

`-metrics` is optional. It takes a Prometheus-compatible base URL before
`/api/v1/query_range`. Use node exporter with `job="node"` and `instance`
equal to the node name, optionally with a port. Only fixed queries for
one, six or 24 hours run. No cluster token goes to the metrics server.

## Diagnose

The overview refreshes every six seconds. Investigate links to unavailable
nodes, placement and readiness problems, failed jobs and runs, and nodes
at or above 90% CPU, memory or disk usage. Open Raft for replication and
membership. Press `/` to search across kinds, owners, labels and status.

- Topology connects primary and canary Routes and template inputs to
  Services, their nonterminal instances and the nodes running them. Pick
  a Route, Service, Secret, Config or Node to filter by it. The view keeps
  all replicas of matching Services so you can see which ones share a node.
  Select an instance for details or use Open details on the focused object.
  These are references by name, not measured traffic or proof a backend
  can serve. Inputs come from the current Service, not older replicas. The
  lists refresh separately, so a missing object may turn up on the next read.
- Node cards show live CPU and memory and the fullest monitored filesystem.
  Open a node for each mount, traffic and disk rates, temperature, load,
  uptime, capacity and the instances placed there. Vitals graphs refresh
  each minute. Gaps mark missing readings. A mount without a reading at
  the end of the selected range shows `n/a` and doesn't trigger a disk
  alert, even if its peak was above 90%. The server supplies the exact
  range end so a slow query doesn't shift the graph.
  Without exporter data, CPU, memory and load use recent agent samples
  in this tab. The Nodes list shows [upgrade status](cli.md#upgrade-status).
  Open a node for the control, supervisor and installed versions and the
  last idle upgrade check.
  `traffic` means ingress requests or local TCP sessions or dials delayed
  the restart.
  Node details and Maintenance also show the last [rescue report](cluster.md#survive-one-supervisor-crash)
  when available. After `consumed`, schedule a drained restart to rearm it.
- A service shows readiness, summed resident memory and CPU (100% per
  core) for running replicas over the last 120 live samples. A second
  sample is needed for CPU counters. A process hidden from the agent
  doesn't contribute a guessed value. Open an instance for task status,
  probes, restart counts and placement.
- A [staged Route](network.md#stage-a-canary) shows the leader's committed
  weight and phase. Open it for both Services and any hold or rollback reason.
  With `canaryMetrics`, `measuring`, `verifying` and `timed` include waiting
  for ingress reports and [checking HTTP traffic](network.md#check-http-traffic-before-promotion).
  At 100%, `verifying` and `timed` can still roll back on HTTP errors or
  latency. For `timed`, the Route and approval dialog show the UTC deadline
  for the whole plan.
  Promote appears only when the leader offers the next manual step.
  Confirming applies only to the Route version shown in the dialog.
- Live logs starts with the last 100 lines of an instance. Choose another
  replica or sidecar, pause the display or filter locally. A tail keeps
  the latest 256,000 characters. Close it or navigate away to disconnect.
  Treat logs, configs, workflow inputs and workload specs as private.

## Maintenance

Open Maintenance for [rolling Jobs](objects.md#rolling-maintenance) and
[supervisor upgrades](cli.md#upgrade-status). The page refreshes with the
overview. It doesn't start upgrades or change scheduling.

- A Job shows how many targets finished, the window end and the last step.
  [Fleet upgrades](cli.md#fleet-upgrades) have no instance link: `restart`
  waits for the supervisor and `settle` checks its return.
  A preflight check can run on a different node from the target. Follow the
  instance link for that attempt. The lists refresh separately, so an
  assignment may be unavailable. For dry runs, the helper still has to
  simulate the update.
- Check Finished maintenance jobs for failures. A failed or cancelled Job
  can still hold nodes. Use Capacity for current reservations and Cluster
  events for recent changes.
- Each node shows its control, supervisor and installed versions, the last
  idle check and the same status as `nothing upgrade status`. Matching labels
  don't establish that it's safe to restart. Recovery only marks nodes
  [reserved for lost replicas](objects.md#recovery-nodes).

## Incident timeline

In Live logs, choose the replica and task, optionally filter or pause the
log, then open Incident timeline. It combines these sources, newest first:

- The last 200 nonempty lines on display, including any partial lines.
  A line must start with a timestamp like `2026-07-01T09:00:00.123Z`
  or `2026-07-01T08:00:00-01:00`, followed by whitespace or end of line.
  Other lines stay together in a separate list, in log order.
- Events for the instance, its owner chain and its node from the last
  1024 cluster events. For a build task, follow the Job back to its Run
  and Workflow. A scheduled Job links back to its Schedule.
- With [`-audit`](#mutation-audit), up to 200 matching writes from the
  retained audit window, excluding `status` operations. Look for the
  Run's `create` record to see which credential started it. A Workflow
  `put` at the same index can be the run counter, not a spec change.
  The report warns if the audit read fails or history is incomplete.
- Node CPU, memory and load samples from the last 120 dashboard polls in
  this tab. A missing or failed `top` read leaves a gap. Earlier samples
  stay in the timeline but don't count as live usage or a baseline for
  CPU rates after recovery. No `-metrics` server is needed.

Events and audit records must match both the object name and UID in the tab
when you opened the report. Unknown UIDs don't match. The owner chain stops
at a missing owner or one created after its child. A node created after
the instance doesn't match either. Events and audit are separate reads,
not a single transaction.

Use the checkboxes to hide sources. Close and reopen to take a new snapshot.
The report doesn't request another tail. The tail keeps running. Switching
replicas or tasks or detecting a new instance UID clears the live buffer.
The log and node samples are by name, not proof of a particular lifetime.
Application timestamps are untrusted and clocks can disagree. Compare the
UTC times to the Raft indexes before inferring an order.

## Pressure history

With `-metrics`, open a node, select 1h, 6h or 24h under Vitals and choose
Pressure history. The report reads Linux pressure stall information (PSI)
from node exporter's pressure collector on open and Refresh only. Each
bar estimates the percentage of time at least one task was waiting on CPU,
memory or I/O. Hover for the time and percentage. This isn't utilization.

The report samples the rate of `node_pressure_*_waiting_seconds_total`
over three minutes for 1h and 6h, or twelve minutes for 24h. Gaps aren't
zero. At end shows `n/a` if the last sample is missing. If multiple series
match a node for a resource, check the exporter's `instance` labels.

These aren't the scheduler's [node pressure](objects.md#node-pressure)
checks. The agent uses ten-second PSI averages and checks disk space
separately. See Capacity for the last reported placement conditions.

## Placement and events

Reports read the cluster when opened. Use Refresh in the dialog for a new
report. The six-second overview refresh doesn't replace your results. The
[placement checks](cli.md#placement-and-dependencies) are the CLI's, using
`nothing web`'s version of the scheduler. The reads can span changes.
Like the CLI, these reports can't verify the leader's worker keys or
whether each worker has sent a heartbeat with its current key.

- Open Pending work on Overview to find assignments, retries and startup
  waits. Follow a link to a Service, Job or Instance and choose Explain
  placement. For a Service or Job, rank 1 is where another copy would fit
  now. Ranked nodes show whether they meet any [Service affinity](objects.md#placement)
  preference. A rejected node shows the first blocker and what to check.
  For a Service, compare [role counts](cli.md#check-role-counts) with the
  ready replica count. Unconfirmed claims are separate from ready holders.
  An Instance shows its actual assignment, not a new placement.
- Capacity on Overview or Nodes shows CPU, memory and any configured
  [disk and IOPS reservations](objects.md#resources) against node totals,
  free dynamic ports, maintenance reservations and the last reported
  [node pressure](objects.md#node-pressure). Use Explain placement to see
  which conditions block a new assignment. Compare with the live graphs
  to distinguish reserved from busy.
- Dependencies on a Service lists referenced inputs and incoming Routes.
  The report doesn't fetch Secret or Config contents or check for missing keys.
- Cluster events on Overview shows the last 1024 [events](api.md#cluster-events)
  across the cluster, newest first. Events on an object filters that window
  by name and kind, including earlier lifetimes. Compare UIDs: a link opens
  the current object, not the revision that generated the event. A delegated
  [promotion](cli.md#delegate-one-promotion), [rollback](cli.md#delegate-one-rollback)
  or [Workflow start](workflows.md#delegate-one-start) shows the credential
  name next to `canaryApproved`, `manualRollback` or the Run's `created` event.
  With [decision events](api.md#cluster-events) enabled, check here or in
  the incident timeline for placement, stop and restart causes, maintenance
  targets and Node scheduling changes.
  With [Raft events](cluster.md#servers) enabled, elections and voter
  changes show the term and member ID instead of an object lifetime.
  The console needs the cluster token for this read. This isn't an audit log.

## Mutation audit

After enabling [auditing](api.md#mutation-audit) on all servers, add
`-audit` to `nothing web` only if every console user should see names and
activity across the cluster. Without it the console has no audit endpoint.
The flag doesn't turn on recording.

Open Mutation audit on Overview for the retained window (up to 4096 writes)
or on an object for its name across all lifetimes. Compare UIDs before
following links to current objects. Filter by actor, action or object and
use Show more for the next 100 matches. Filtering happens in the browser.
Refresh reads from the leader again and clears the filter.

`admin` includes the console, not an individual login. A warning marks
the last index that might have missing records, including a partial batch.
Use [audit export](cli.md#export-the-audit-trail) to track a cursor.

## Backup drill report

To show the last reported backup on Overview, give the UI read-only
access to [one local report](cli.md#monitor-a-backup-drill), not the key,
backup token or archives:

```sh
nothing web -socket /run/operator/ui.sock -origin https://ops.example.com \
  -backup-report /srv/monitor/last-backup.json -backup-max-age 90m \
  -drill-max-duration 10s
```

Each refresh checks the same limits as `doctor`. It shows request time,
age, source Raft index, retained count and isolated drill duration. A
missing or invalid report replaces those numbers with a warning. Omit
`-drill-max-duration` to skip the duration check. The report isn't signed
and the page doesn't verify archives or test workload recovery.

Add `-replacement-report /srv/monitor/last-replacement.json` and
`-replacement-max-age 48h` together to monitor a separate offline
[replacement drill](cli.md#monitor-a-backup-drill). Overview shows its
source index, archive age, duration, voter count and number of Secrets
resealed. When the report includes a final seed boot, Overview shows how
much of that duration went to booting the new voters and testing replication.
Upgrade the console before the drill writer. Older consoles reject the new
report fields. A drill that resealed no Secrets shows a warning, including
when the omitted cluster signer was the only Secret. Keep the token files
off the console host.

## Check Secret rotation

Open a Secret and choose Check rotation. The leader checks worker heartbeats
before counting launch versions. Missing or stale reports count as unknown.
If the leader can't confirm the requested version, the console omits the
counts. Individual rows are a separate read without heartbeat verification.
The console compares the
Secret object version with the last reported launch version for each task
in nonterminal Instances, including sidecars and tasks still waiting to
start. Choose Refresh to read again. The reads can span changes. The report
omits key names, values, templates and status messages.

Set `reportSecretVersions: true` in the [agent config](cluster.md) on the
nodes running those tasks to see launch versions. Upgrade servers and both
agent parts first. Older agents reject unknown config keys and older servers
can drop the field. Without a report, a running task's version is unknown.

- Same version means the last report matched that version for the command
  or environment, including shared env before task overrides. It doesn't
  prove that the application used it. Node reports can lag or be wrong.
- Earlier version needn't mean a failed restart. Changing another key can
  advance the object version without changing this task's command or env.
  The version alone doesn't trigger a restart.
- Files are separate. The report shows the reference, not the last render
  or whether the application reloaded. Check the file's
  [`onChange`](objects.md) policy and the application before retiring a credential.

For counts verified by the leader, use the [CLI rotation
check](cli.md#check-secret-rotation). It counts task reports from nodes
without a fresh heartbeat as unknown.

## Simulate node loss

From Overview or Nodes, choose Simulate node loss. The simulator never
drains nodes, changes membership or writes to the cluster.

Under Worst immediate loss, choose Any one rack or Any one node and
press Simulate. This runs the same availability check as
[`nothing doctor --failure-domain rack`](cli.md#doctor) or `--failure-domain name`.
Raft can keep quorum while a Service falls below `minAvailable` (at least
one ready copy). Each row shows that object's worst case, which can be a
different rack for each Service. The check skips `every` and scaled-to-zero
Services. It excludes ready nodes missing the label and nodes at risk from
a maintenance update or reboot. It requires Raft catch-up status and a
fresh read of Jobs. It doesn't try replacements or check spare capacity.

To estimate recovery instead, check individual nodes or choose a specific
domain such as `rack=east`, then press Simulate. The listed nodes fail
together in the estimate.

Each run reads nodes, Raft status, services and instances again. Those
reads can span changes. Like `nothing resilience --lose-domain`, it
matches an exact label value on the new node list, including offline
nodes. It lists matches and warns about nodes with a missing or empty
label. Those nodes aren't counted as lost. If nothing matches, refresh
and reopen the simulator to see the current choices.

As in [`nothing resilience --lose`](cli.md#resilience), quorum is an
estimate based on ready voters, not a Raft probe. Learners and nodes
reporting `supervisor-only` don't vote.

Each affected service shows how many live instances it loses, how many
ready copies remain before replacements, lost mounts, where replacements
fit and why any are unplaced. A fit is a capacity estimate, not a promise
of readiness. Without quorum even replacements that fit can't start.

When quorum remains and all replacements fit, the simulator shows the
percentage of CPU and memory still unreserved across schedulable nodes.
It shows disk and IOPS separately when offered. These are reservations,
not measured load or free filesystem space.

Under Minimum spare, enter a whole percent from 1 to 100 for each check
you want. For example, `20` for CPU and memory and `10` for disk matches
`nothing resilience --minimum-spare 20% --minimum-spare-disk 10%`.
Leave IOPS blank to skip that check. A missing offer isn't a pass: if no
remaining schedulable node offers disk, the UI can't verify a disk minimum.
All checks need quorum, room for replacements, Raft catch-up status and
CPU and memory totals for every schedulable node. Meeting the minimum
doesn't mean every service stays available.

## Compare with Git

Open Repositories to see a [Git set's policy](cli.md#repository-policy),
approved commit and related live objects. Each member links back to its
policy. Editing a policy doesn't start a fetch or redirect a running
writer. It invalidates the writer's pin. The console comparison never uses
that policy's URL or branch.

To enable Git drift, give `nothing web` one source, a repository-relative
`-git-dir` and a `-git-set` label. Omit the Git flags to leave the button
and endpoint disabled. The [Git drift](cli.md#git-drift) requirements and
manifest limits apply to both sources.

For a trusted local checkout, use an absolute path:

```sh
nothing web -socket /run/operator/ui.sock -origin https://ops.example.com \
  -git-repo /srv/deploy -git-dir manifests -git-set prod
```

The console reads committed `HEAD` without fetching. Give the UI user read
access only. Protect the checkout, including `.git` and its config, from
untrusted writers. Update it separately.

For a remote branch, replace `-git-repo` with `-git-remote` and `-git-branch`:

```sh
nothing web -socket /run/operator/ui.sock -origin https://ops.example.com \
  -git-remote https://github.com/example/deploy.git -git-branch main \
  -git-dir manifests -git-set prod
```

Use a reviewed anonymous HTTPS URL without credentials, query, fragment or
redirects. SSH isn't supported. Give a short branch name like `release/1`,
not a tag, commit or `refs/heads/` path. Limit outbound access and budget
disk and bandwidth for the whole shallow fetch, not just `-git-dir`.

Each open or Refresh fetches that branch into a fresh private directory,
without checking out files or following submodules. The console reads the
manifests and confirms the remote tip before reading live objects. The
fetch, read and tip check share a 10-second timeout within the 15-second
request. The console discards the snapshot even on failure. If the tip
moved or the read failed, refresh to retry. There's no cached fallback.

Open Git drift on Overview or an object in the set. With either source,
the console lists Services, Routes, Configs, Schedules and Workflows on one
server that reports startup catch-up. The browser can't choose a source,
base branch, directory or set. Only one comparison runs at a time. No periodic
Git reads, working tree changes, dry applies or cluster writes.

- Changed lists field paths only by default. Labels, maps and lists each
  count as a whole. Unknown fields show as a change to their enclosing object.
- Source only means labels and spec match, but the recorded commit differs
  or is missing, or rollback paused sync. Check holds before resuming.
- Missing from cluster means only Git has that name. An orphan is in the
  live set but not Git. Ownership conflict means the name belongs to
  another set, an unmanaged object, a preview or a controller.

Add `-git-values` to show selected settings to everyone with console access,
for example `spec.replicas (live: 3, Git: 2)`. `unset` means the field is
absent, not that its default is zero. The comparison shows counts, switches
and durations for Service placement and rollout, resource reservations and
limits, Route canary percentage, gRPC and limits, Schedule retention and
suspension, and Workflow concurrency, retention, deadline and workspace
settings. It doesn't expand added or removed objects or show commands,
environment variables, inputs, labels or Config data.

The reads can lag or span changes. This isn't an approval or a check that
an apply would succeed. Run [`nothing sync --preview`](cli.md#git-sync)
against the same checkout or remote branch and review the commit before
approving it.

### Propose a change on GitHub

Add `-git-github OWNER/REPO:BASE` to either command above, for example
`-git-github example/deploy:main`. For objects in that set, Git drift &
propose PR replaces the Edit and Delete buttons. This is a UI preference,
not a permission check. Other actions, including rollback, still change
live state and the console still has cluster root access.

1. Open Git drift. View manifests links to `-git-dir` at the exact commit
   compared. Make sure the source matches that GitHub repository and the
   commit is available there. Links alone don't check either.
2. Edit in Git and push a topic branch to the same repository. Use simple
   branch names like `deploy/web-2` (letters, digits, `_`, `-`, `.`, `/`).
3. Enter the pushed branch in the report. Compare opens GitHub in a new
   tab. Verify both branches and the diff there before creating the PR.
   The browser link compares current tips, not the commit in the report.
   Alternatively, use the displayed [`nothing pr`](cli.md#open-a-draft-pr)
   command on a separate machine to preview and approve a draft based on
   the compared commit. Never put a GitHub token in the console.
4. After merge, update any local checkout and review `nothing sync --preview`.
   Creating or merging the PR doesn't run sync.

The links use your browser's GitHub session. No GitHub credential goes
in the console. The URLs contain the repository and either the commit and
manifest directory or the two branches. The console doesn't send cluster
objects or the referring page URL to GitHub.

### Submit a draft from the console

To add a Create draft PR button, run a separate `nothing pr serve` process
as a dedicated user with no cluster access. Give only that process
`NOTHING_GITHUB_PR_TOKEN` as for [nothing pr](cli.md#open-a-draft-pr):
Contents read and Pull requests write for one repository. Use a private
runtime directory owned by that user (0750), umask 0077 and a primary
group shared only with the UI user. The socket is 0660. Never proxy it.
Anyone who can connect can open drafts. Keep the UI and broker off
untrusted workers. Review what opening a draft can trigger in your CI.

```sh
# Broker service
nothing pr serve -socket /run/drafts/pr.sock -repo example/deploy -base main

# UI service, without the GitHub token
nothing web -socket /run/operator/ui.sock -origin https://ops.example.com \
  -git-repo /srv/deploy -git-dir manifests -git-set prod \
  -git-github example/deploy:main -git-pr-socket /run/drafts/pr.sock
```

The repository and base must match on both sides. A remote Git source
must use the same base branch. This covers the entire PR, not just files
under `-git-dir`. Only enable it if all operators may open drafts from
any pushed branch in the repository.

1. Open Git drift and enter the pushed branch. Choose Preview draft PR.
   The broker checks the GitHub base against the compared commit and
   reads the topic tip. No write yet.
2. Check the title, repository, branches, both commits and the linked
   diff. Choose Create draft PR within five minutes. Keep the requests on
   one UI process. It holds one pending preview in memory. Another preview,
   a failed comparison, a new base or a restart invalidates it.
3. The broker checks both tips again before submitting and verifies the
   returned draft. Follow the link and check the final diff. A push can
   race creation. On any submission error, check GitHub before retrying.
   Each submission spends the preview even if the reply is lost.

This doesn't push, merge, approve a Repository revision or run sync.
Omit `-git-pr-socket` to keep links and the standalone CLI only.

## Deployment timeline

Open a Service or Route and choose Deployment timeline. It groups recent
[events](api.md#cluster-events) by generation, newest first, for the current
spec and up to ten earlier ones. Expand Spec to see the desired workload or
routing rules, not proof of what ran or served traffic. The summary shows
the latest reported counts and rollout guard for a Service, or the traffic
split and any hold or rollback reason for a Route. Use Promote to review
and approve a pending manual traffic step.

The object and events are separate reads. Refresh updates both. Only events
for this UID up to the displayed version count, even if the name was reused.
Events can lag or fall out of the last 1024 cluster events. A missing event
doesn't mean a change didn't happen. Revisions are still available when the
event read fails.

Use Review gN to compare generation N's spec with the current
one before choosing Roll back. Other editable kinds have the same controls
under Revisions. Upgrade servers and `nothing web` first. The console
requires the UID and version you reviewed, even for a status-only change.
It doesn't retry on an older server's unchecked endpoint. On conflict,
reopen the object and review it again.

Rollback applies the retained spec as a new generation. It keeps current
labels, pauses sync for Git-managed objects and clears staged Route approvals.
It doesn't restart a Service's rollout guard, reverse migrations or restore
application data. Check health and traffic after the change.

## Make changes

On a Service, Job, Workflow, Schedule, Route, Pool, Repository or Config list
or detail page, Create starts with a JSON example of that kind. Other pages
start with a Service. The example Pool has `max: 0` and the example
Schedule starts suspended.

Create or edit one object as JSON or YAML. Preview runs a dry apply. Apply
checks the generation again. If someone else changed the spec, reopen the
editor. Delete requires typing the name.
Changes are live, not edits to files in source control. A failed write
isn't replayed on another server. Inspect the result before retrying.

Services, Routes, Configs, Schedules and Workflows with a `gitset` label
show the set, the commit recorded by [Git sync](cli.md#git-sync) if any,
and a warning on a rolled-back object that pauses the set. Those fields
come from the cluster even without a checkout. A running sync can overwrite
a live edit or recreate a deleted object. Change the manifests for lasting edits.

Use a node's scheduling editor to cordon, drain or accept new placements.
Labels and capacity come from the agent. Preview garbage collection before
running it. Start a schedule or workflow, approve a job, rerun or retry
failed work, or cancel a run or job from its page. Generated objects link
to their owner. Secret pages show key names only. Use the CLI for secret
values, credentials, membership changes and host installation.
