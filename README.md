<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/icon-dark.svg">
  <img src="docs/icon.svg" width="72" alt="">
</picture>

# nothing

A cluster scheduler in one Go binary. Every node runs `nothing agent`.
Three of them are also servers: they keep the cluster's objects in Raft
(written here, `internal/raft`), and the leader runs the controllers that
move the cluster toward what the objects ask for. The same binary is the
CLI.

What runs where is YAML you `apply`, like Kubernetes but smaller: nine
kinds, no pods or deployments, no CRDs.

| Kind | What it does |
| --- | --- |
| `Service` | keeps `replicas` instances running (or one on `every` node, or `stable` ones named `pg-0`, `pg-1`), rolled out a generation at a time |
| `Job` | runs to completion with retries and priority; `every: true, parallel: 1` runs one node at a time, [maintenance](docs/objects.md#rolling-maintenance) verifies reboots |
| `Workflow` | jobs with `needs`, inputs, outputs, a `matrix` and approvals, each start a `Run` |
| `Schedule` | makes a `Job` on a cron (`zone`, `concurrency`, `keep`), or a workflow's `Run`; `job: {every: true}` runs it once on every matching node |
| `Route` | sends a host name and path to a Service through every agent's ingress, with optional fixed or staged canary traffic and [HTTP rollback checks](docs/network.md#check-http-traffic-before-promotion) |
| `Secret` | values sealed in Raft, for `${secret.NAME.KEY}` |
| `Config` | plain values, for `${config.NAME.KEY}` |
| `Pool` | an AWS Auto Scaling group or GCP managed instance group, grown for work that fits nowhere and shrunk when idle |
| `Repository` | pins a Git set's source and approval policy for [nothing sync](docs/cli.md#repository-policy) or the [leader](docs/cli.md#agent-reconciliation) |

The cluster writes `Node`, `Instance` and `Run` objects itself.

Runs are processes (`exec`) or containers: containerd through `ctr` on
Linux, and Apple's `container` on macOS. An instance can reserve CPU,
memory, disk space and IOPS for placement. Linux cgroups enforce only CPU
and memory: memory is a hard cap, CPU a share, and `limit` caps CPU or lets
memory burst.

## Install

Each [release](https://github.com/zoctl/nothing/releases) has nothing for
Linux (arm64, amd64, arm) and macOS (arm64, amd64), the agent's zgap
packages for Linux arm64 and amd64, and `checksums.txt`. `install.sh`
fetches the binary for this machine, checks it against `checksums.txt`
and puts it in `~/.local/bin`; that's the CLI, and the agent on a node
that's set up by hand:

```sh
curl -fsSLO https://raw.githubusercontent.com/zoctl/nothing/main/install.sh
sh install.sh   # NOTHING_VERSION=v0.1.0 for another, NOTHING_INSTALL_DIR=... elsewhere
```

Where there's no binary it builds the same tag with Go. The checksums
come from the same release, so they catch a bad download, not a
tampered release. For signed build attestations see [release
provenance](docs/development.md#release-provenance). The agent runs on
Linux and macOS. The zgap packages target Linux.

## Start a cluster

Three nodes, each a server. A release's package and
[zgap](https://github.com/zoctl/zgap) put the agent on one:

```sh
nothing token > token
zgap deploy nothing-0.2.0-linux-arm64.zgap --sudo --target admin@10.0.0.11 \
  --set NAME=node1 --set ADVERTISE=10.0.0.11:4650 --set SERVER=true \
  --set 'SERVERS=["10.0.0.11:4650","10.0.0.12:4650","10.0.0.13:4650"]' \
  --set TOKEN="$(cat token)"
```

Repeat on the other two nodes with their own `NAME` and `ADVERTISE`.
In `examples/web.yaml`, replace the example URL with a release binary for
your nodes that accepts `-listen` and serves `/healthz`. Set the database
URL and route for your app. Then, from anywhere that reaches a server:

```sh
export NOTHING_ADDR=http://10.0.0.11:4650 NOTHING_TOKEN="$(cat token)"
nothing apply -f examples/web.yaml
nothing get services
nothing logs -f '^web-'
```

That's plain HTTP with the token in every request: fine on a network
nobody else is on, and not otherwise. [docs/tls.md](docs/tls.md) has the
other way.

## Docs

| Doc | What's in it |
| --- | --- |
| [docs/cluster.md](docs/cluster.md) | the agent's config, operator roles, service accounts and revocation, namespaces, quotas, isolated workers and recovery nodes, a node by zgap, expiring worker credentials and one-run workers, fleet upgrades that wait for traffic to finish, supervisor handoff, crash recovery, quorum checks and timed fallback for supervisor trials, GC of old images and files, adding and removing servers |
| [docs/tls.md](docs/tls.md) | the cluster CA, signer recovery, automatic node and private ingress certificate renewal, switching a running cluster |
| [docs/objects.md](docs/objects.md) | a service or job's spec, `${...}`, stopping, rollouts and rollbacks, priority classes, manual preemption, placement, topology spread, rebalancing by reservation and pressure, resources and limits |
| [docs/workflows.md](docs/workflows.md) | job dependencies, inputs and outputs, matrices, approvals, reusable definitions, run tokens, one-start grants, disposable builders, artifact mirrors, signed package publication and staging with migration checks and canary deadlines, push and approved PR hooks, revocable grants, GitHub commit status and expiring PR previews with early cleanup |
| [docs/ci-distributed.md](docs/ci-distributed.md) | remote execution and a shared action cache with everything, or independent build and test jobs |
| [docs/web.md](docs/web.md) | private operator UI, topology, maintenance, upgrades and supervisor rescue status, deployment and incident timelines with audit identities, placement, worst-case domain loss and recovery estimates, local and remote Git policy diffs and draft PR submission, backup and replacement drills, heartbeat-checked Secret rotation counts, audit, events, logs and graphs of health and resource pressure |
| [docs/cli.md](docs/cli.md) | the commands, cluster diagnostics, role counts and DNS checks, canary and delegated Secret rotation checks, audit export, Git drift alerts, remote sync and draft PRs, sizing from live and saved readings, leader and CLI autoscaling, Pool cost previews, rollout guards, node loss simulation, scheduled backups, replacement seed boot drills and recovery |
| [docs/network.md](docs/network.md) | the cluster's DNS zone and freshness checks, socket activation, HTTP, HTTPS and gRPC ingress, public certificates with ACME, staged canaries with traffic checks and deadlines, local TCP routes and session handling on role loss |
| [docs/pools.md](docs/pools.md) | AWS and GCP groups, shared demand, growth limits and estimated hourly budgets |
| [docs/etcd.md](docs/etcd.md) | the etcd v3 gateway, for Patroni |
| [docs/api.md](docs/api.md) | endpoints, scoped credentials, delegated deployments and approvals, audit, events, metrics and Prometheus discovery |
| [docs/development.md](docs/development.md) | building, releasing and where the code is |

`examples/` has a service behind the ingress with a secret, a container
on a volume, a nightly backup, one exporter per node and a CI workflow
that tests and builds with everything and packages with zgap.

## Build

```sh
make build        # bin/nothing
make install      # into ~/.local/bin (BINDIR=... to change it)
make check        # the Go pins, gofmt, no cgo, vet, tests with -race, cross builds, examples
```

## Security

Report a hole privately, as `SECURITY.md` says. It also lists what the
cluster token can do, which is everything. Use a
[scoped token](docs/cluster.md#scoped-workers) for a static worker or
[enroll a new worker](docs/cluster.md#network-enrollment) without restarting servers.

## License

Apache License 2.0 (`LICENSE`), Copyright 2026 Zoxobit LLC. `NOTICE` lists
what's included from others. Contributions are welcome, under the same
license (its section 5).
