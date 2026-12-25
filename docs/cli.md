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
