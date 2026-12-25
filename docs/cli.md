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
nothing ui                      # move around the cluster, as k9s
nothing web -socket /run/operator/ui.sock -origin https://ops.example.com  # docs/web.md
nothing rollback service web
nothing node drain node2
nothing node gc -dry node2       # unused images and finished instances' files it would remove
nothing secret set web databaseURL < url.txt   # one value, the rest kept
nothing run release -i ref=v1.2 -f   # a workflow's run, followed (docs/workflows.md)
nothing cancel release-42
nothing run thumbs -i image=a.png -k a.png -p 5   # a queue's item, by key and priority
nothing delete runs -l workflow=thumbs           # every object of a kind with the labels
```

`nothing edit service web` (or `nothing edit svc/web`) opens the live
labels and spec as YAML. Set `NOTHING_EDITOR`, `VISUAL` or `EDITOR`, in
that order of preference (default `vi`). Arguments work, for example
`NOTHING_EDITOR='code --wait'`. The editor must wait for you to finish.

Save and quit to apply. Quit without changes or empty the file to cancel.
In a terminal, invalid YAML reopens with the error at the top. Keep the
same kind and name. `-dry` checks what would change without applying it.
This edits the cluster, not your local manifests. The next `apply` of an
old file can undo it.

The CLI rechecks the object's identity and labels before submitting. The
server checks the spec generation at apply time. If the edit fails, the
CLI prints the path to your draft. On a conflict, run `edit` again and
bring your changes across to the current YAML.

Use `edit` for objects you apply yourself, not jobs created by a schedule
or run, or objects the cluster writes. Use `nothing secret set` for Secrets
so the editor never needs a copy of their values.

`nothing logs` with an instance's name prints its log as it is. With a
regexp, or nothing, it prints every live instance's whose name matches
(`-a` finished ones too), each line after the instance's name. `-n N`
is the last N lines of each (all of it by default), `-f` keeps
following and takes in new instances as they start, `-run` picks a
sidecar.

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
and `b` rolls back after asking, `c` `u` and `r` cordon, uncordon and
drain a node, `t` runs a schedule's job or starts a workflow's run, `s`
cancels a run or a job after asking and `x` reveals a secret.
Instances and nodes have CPU and memory columns from `/v1/top`;
`N` `A` `C` `M` sort by name, age, CPU and memory. `?` lists the keys.
It needs no module past the standard library: the terminal is set raw
and drawn with escape codes.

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

## Resilience

`nothing resilience` tests losing each node in turn.
`nothing resilience --lose node1,node2` tests losing both together.
It only reads Raft status, nodes, services and instances, once each.
Those reads can span changes.

`voters` counts Raft peers whose address still matches a ready node, out
of all voters. Learners don't vote. `quorum` is the majority needed for
writes. This estimates availability from node readiness, not a Raft probe.
Without quorum even replacements that fit can't be scheduled.

`singletons` lists services configured for one replica. Each scenario
shows lost local volumes by name and the services that lose live instances.
`ready` counts ready copies left before replacements. `volumes` names the
lost mounts as `node/volume`: a volume of the same name elsewhere doesn't
move the data. `fits` lists a node per replacement. `unplaced` gives the
shortfall and why. Stable ordinals wait for their node. An `every` service
doesn't need another copy elsewhere.

The test places only the lost copies still needed, in service name order,
using the scheduler's rules and reservations, not measured load. It assumes
no new nodes, rollouts or job starts and doesn't predict startup or health.

Add `--fail` for a preflight. After printing all scenarios it exits 1 if
any would lose quorum, leave an affected service without a ready copy,
fall below `minAvailable`, lose a mounted volume or leave a replica unplaced.
`--require-quorum` gates only on voter count, for control upgrades where
workloads stay up. Without either flag the findings are informational.

## Offline snapshots

`nothing snapshot` works on local files only. Copy `raft/snapshot.json`
from a stopped server's `dataDir` to a private offline workspace. Use the
same version of `nothing` as the server. The file must exist (Raft normally
compacts after 4096 applied entries) and be at most 128 MiB.

The reported Raft index is the recovery point. It can be older than the
last committed write. The log doesn't say which later entries committed,
so `save` never replays it or forces compaction. This backs up replicated
state, not volumes, agent files or workload data on disk.

Generate a separate key once, in a private directory. Use 32 random binary
bytes, mode `0600`, not a password, hex string or cluster token. The CLI
can't tell how the key was generated. Keep it apart from the backup.
Keep the original cluster token separately too: values sealed by the
server still need it.

```sh
(umask 077; set -C; openssl rand 32 > recovery.key)
nothing snapshot save -key-file recovery.key -in snapshot.json -out backup.enc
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
