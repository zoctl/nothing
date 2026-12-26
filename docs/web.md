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

- Node cards show live CPU and memory and the fullest monitored filesystem.
  Open a node for each mount, traffic and disk rates, temperature, load,
  uptime, capacity and the instances placed there. History refreshes each
  minute. Without exporter data, CPU, memory and load use recent agent
  samples in this tab. Missing measurements aren't zero. The Nodes list
  shows [upgrade status](cli.md#upgrade-status). Open a node for the control,
  supervisor and installed versions and the last idle upgrade check.
- A service shows readiness, summed resident memory and CPU (100% per
  core) for running replicas over the last 120 live samples. A second
  sample is needed for CPU counters. A process hidden from the agent
  doesn't contribute a guessed value. Open an instance for task status,
  probes, restart counts and placement.
- A [staged Route](network.md#stage-a-canary) shows the leader's committed
  weight and phase. Open it for both Services and any hold or rollback reason.
  When the next step needs approval, Promote shows the target percentage.
  Confirming applies only to the Route version shown in the dialog.
- Live logs starts with the last 100 lines of an instance. Choose another
  replica or sidecar, pause the display or filter locally. A tail keeps
  the latest 256,000 characters. Close it or navigate away to disconnect.
  Treat logs, configs, workflow inputs and workload specs as private.

## Placement and events

Reports read the cluster when opened. Use Refresh in the dialog for a new
report. The six-second overview refresh doesn't replace your results. The
[placement checks](cli.md#placement-and-dependencies) are the CLI's, using
`nothing web`'s version of the scheduler. The reads can span changes.

- Open Pending work on Overview to find assignments, retries and startup
  waits. Follow a link to a Service, Job or Instance and choose Explain
  placement. For a Service or Job, rank 1 is where another copy would fit
  now. Ranked nodes show whether they meet any [Service affinity](objects.md#placement)
  preference. A rejected node shows the first blocker and what to check.
  An Instance shows its actual assignment, not a new placement.
- Capacity on Overview or Nodes shows claims against reported totals,
  free dynamic ports and maintenance reservations. Compare with the live
  graphs to distinguish reserved from busy.
- Dependencies on a Service lists referenced inputs and incoming Routes.
  The report doesn't fetch Secret or Config contents or check for missing keys.
- Cluster events on Overview shows the last 1024 [events](api.md#cluster-events)
  across the cluster, newest first. Events on an object filters that window
  by name and kind, including earlier lifetimes. Compare UIDs: a link opens
  the current object, not the revision that generated the event. The console
  needs the cluster token for this read. This isn't an audit log.

## Check Secret rotation

Open a Secret and choose Check rotation. The report compares its current
object version to the version each task last reported expanding at launch.
It lists references in nonterminal Instances, including sidecars and tasks
still waiting to start. Choose Refresh to read again. The reads can span
changes. The report omits key names, values, templates and status messages.

Set `reportSecretVersions: true` in the [agent config](cluster.md) on the
nodes running those tasks to see launch versions. Upgrade servers and both
agent parts first. Older agents reject unknown config keys and older servers
can drop the field. Without a report, a running task's version is unknown.

- Same version means the supervisor expanded that version in the command
  or environment, including shared env before task overrides. It doesn't
  prove that the application used it. Node reports can lag or be wrong.
- Earlier version needn't mean a failed restart. Changing another key can
  advance the object version without changing this task's command or env.
  The version alone doesn't trigger a restart.
- Files are separate. The report shows the reference, not the last render
  or whether the application reloaded. Check the file's
  [`onChange`](objects.md) policy and the application before retiring a credential.

## Simulate node loss

From Overview or Nodes, choose Simulate node loss, check one or more
nodes and press Simulate. It assumes those nodes fail together. Change
the selection to compare scenarios. Each run reads Raft status, nodes,
services and instances again. Those reads can span changes. The simulator
never drains nodes, changes membership or writes to the cluster.

As in [`nothing resilience --lose`](cli.md#resilience), quorum is an
estimate based on ready voters, not a Raft probe. Learners and nodes
reporting `supervisor-only` don't vote.

Each affected service shows how many live instances it loses, how many
ready copies remain before replacements, lost mounts, where replacements
fit and why any are unplaced. A fit is a capacity estimate, not a promise
of readiness. Without quorum even replacements that fit can't start.

When quorum remains and all replacements fit, the simulator shows the
percentage of CPU and memory still unreserved across schedulable nodes,
as in `nothing resilience --minimum-spare 20%`. Missing capacity totals
or Raft catch-up status leave this unknown. This isn't measured load.

## Make changes

Create or edit one Service, Job, Workflow, Schedule, Route, Config or Pool
as JSON or YAML. Preview runs a dry apply. Apply checks the generation
again. If someone else changed the spec, reopen the editor. Revisions
shows previous specs for rollback. Delete requires typing the name.
Changes are live, not edits to files in source control. A failed write
isn't replayed on another server. Inspect the result before retrying.

Services, Routes, Configs, Schedules and Workflows with a `gitset` label
show the set, the commit recorded by [Git sync](cli.md#git-sync) if any,
and a warning on a rolled-back object that pauses the set. The page doesn't
read Git or verify the commit. A running sync can overwrite a live edit or
recreate a deleted object. Change the manifests for lasting edits.
Use a node's scheduling editor to cordon, drain or accept new placements.
Labels and capacity come from the agent. Preview garbage collection before
running it. Start a schedule or workflow, approve a job, rerun or retry
failed work, or cancel a run or job from its page. Generated objects link
to their owner. Secret pages show key names only. Use the CLI for secret
values, credentials, membership changes and host installation.
