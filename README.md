# nothing

A cluster scheduler in one Go binary. Every node runs `nothing agent`.
Three of them are also servers: they keep the cluster's objects in Raft
(written here, `internal/raft`), and the leader runs the controllers that
move the cluster toward what the objects ask for. The same binary is the
CLI.

What runs where is YAML you `apply`, like Kubernetes but smaller: seven
kinds, no pods or deployments, no CRDs.

| Kind | What it does |
| --- | --- |
| `Service` | keeps `replicas` instances running (or one on `every` node, or `stable` ones named `pg-0`, `pg-1`), rolled out a generation at a time |
| `Job` | runs to completion, retried up to `retries` times |
| `Schedule` | makes a `Job` on a cron (`zone`, `concurrency`, `keep`); `job: {every: true}` runs it once on every matching node |
| `Route` | sends a host name (and path) to a service through every agent's ingress |
| `Secret` | values sealed in Raft, for `${secret.NAME.KEY}` |
| `Config` | plain values, for `${config.NAME.KEY}` |
| `Pool` | an AWS Auto Scaling group or GCP managed instance group, grown for work that fits nowhere and shrunk when idle |

The cluster writes `Node` and `Instance` objects itself.

Runs are processes (`exec`) or containers: containerd through `ctr` on
Linux, and Apple's `container` on macOS. A run with an `image` takes
whichever the node has; `runtime:` picks one. In a container, `exec`
replaces the image's entrypoint and command; `args` alone go to its
entrypoint in place of its command, as with `docker run`. A containerd
container may open as many files as Docker allows (up to 1048576, not
`ctr`'s 1024): the agent names itself as `ctr`'s runc, through the link
`runc` in its data directory, and raises the limit before runc starts it.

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
tampered release. The agent runs on Linux; on macOS the binary is the
CLI. To set up nodes, deploy the package as in [Run a cluster](#run-a-cluster).

## Build

```sh
make build        # bin/nothing
make install      # into ~/.local/bin (BINDIR=... to change it)
make check        # gofmt, no cgo, vet, tests with -race, cross builds, examples
make package      # dist/nothing-<version>-linux-arm64.zgap (ARCH=amd64 for x86)
make release      # what a release carries, in dist/
```

Releases: `make check`, then push a `v*` tag. The release workflow runs
the checks on Linux and macOS, `make release` with zgap, and publishes
`dist/`.

## Run a cluster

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
| `token`, `tokenFile` | the cluster token (`nothing token` makes one). Every request needs it, and it keys the secrets |
| `ip` | where instances' ports are; the host of `advertise` when empty |
| `bind` | `:4650` |
| `dataDir` | `/var/lib/nothing`: Raft's log and snapshots, instance directories |
| `labels` | what placement selects on |
| `volumes` | host volumes: name to path |
| `cpu`, `memory` | millicores and MiB to offer; the whole machine when 0 |
| `runtimes` | limit to some of `exec`, `containerd`, `container`; every one found when empty |
| `containerd` | `ctr` (found on `PATH`), `namespace` (`k8s.io`, where zgap imports images) |
| `container` | `cli`: Apple's `container`, found on `PATH`; needs `container system start`, and is added when it answers if that comes after the agent starts. `user`: for an agent run as root (a launchd daemon), the user whose login session runs the container services; the CLI runs as them through `launchctl asuser` and `sudo`, and they get the instance directories |
| `dns` | `listen` (`127.0.0.1:5354`, `off` for none), `domain` (`nothing`) |
| `ingress` | `listen`; no ingress when absent |
| `tls` | `ca`, `cert`, `key`: the API and the etcd gateway are served in TLS, and agents reach each other over HTTPS, trusting that CA only ([TLS](#tls)) |
| `etcd` | servers only: `listen` (`:2379`) serves etcd's v3 API, `users` names a Secret of user: password |
| `tuning` | `heartbeatTTL` (30s), `gcAge` (15m), `nodeGC` (24h), `serverGC` (off): a server silent this long leaves Raft, as long as three stay |

Ship it with zgap, once per node (`deploy/zgap.yaml` lists the vars),
from a release's package or one `make package` built:

```sh
zgap deploy nothing-0.1.0-linux-arm64.zgap --sudo --target admin@10.0.0.11 \
  --set NAME=node1 --set ADVERTISE=10.0.0.11:4650 --set SERVER=true \
  --set 'SERVERS=["10.0.0.11:4650","10.0.0.12:4650","10.0.0.13:4650"]' \
  --set TOKEN="$(cat token)"
```

Restarting an agent (an upgrade) stops its runs and starts the same
instances again when it's back. It tells the servers first that they
aren't ready and hold no roles, so the names and the ingress stop sending
callers before the runs get their signals; with no server answering it
stops them after 5s all the same. A node silent for 30s is down: its
instances are lost and placed elsewhere.

### TLS

Without `tls` everything is plain HTTP, the token in every request with
it: fine on a network nobody else is on, and not otherwise. With it, each
node has the cluster CA's certificate and its own certificate and key,
which `nothing cert` makes. The CA's key is in no file: `ca` prints it,
for wherever secrets are kept, and `sign` takes it from `NOTHING_CA_KEY`.
A node's key is made on the node and stays there.

```sh
# once: the certificate in ca.pem, the key straight into a vault
nothing cert ca -cert ca.pem | vault kv put secret/nothing ca-key=-
# on each node, with every name and address it's reached by:
nothing cert request -key /etc/nothing/tls/key.pem node1 10.0.0.11 localhost 127.0.0.1 > node1.csr
# where the CA's key can be read:
NOTHING_CA_KEY="$(vault kv get -field=ca-key secret/nothing)" nothing cert sign -ca ca.pem < node1.csr > cert.pem
```

```yaml
tls: {ca: /etc/nothing/tls/ca.pem, cert: /etc/nothing/tls/cert.pem, key: /etc/nothing/tls/key.pem}
```

The zgap package writes that block from `--set TLS='{"ca":...}'`, the
three files being on the node already.

`nothing cert check -ca ca.pem -cert cert.pem -days 60 node1 10.0.0.11`
fails when a certificate lacks a name or ends within the days, each
server's `/v1/metrics` says when its certificate ends
(`nothing_tls_certificate_not_after_seconds`), and a renewed certificate
is served without a restart. Go's TLS defaults are
left as they are (TLS 1.3 with the X25519MLKEM768 key exchange between
agents). Off a node the commands take `NOTHING_ADDR=https://...` and
`NOTHING_CACERT=ca.pem`; on one they read the config. The ingress stays
HTTP: put what terminates TLS for the outside in front of it.

A machine a pool makes has nobody to sign for it. Give the cluster its
CA as the Secret `cluster-ca` (`cert` and `key`) and such a machine asks
for its certificate before its agent starts, with the CA's certificate
and the token it was given:

```sh
NOTHING_CONFIG=/etc/nothing/agent.yaml nothing cert issue \
  -key /etc/nothing/tls/key.pem -cert /etc/nothing/tls/cert.pem "$(hostname)" "$address"
```

Any server signs, for 825 days at most. That gives away nothing the
token doesn't: whoever has it reads every Secret. Without the Secret the
cluster signs nothing.

A running cluster switches without stopping: give every node its
certificate and `tls` with `plain: true`, one at a time. Such a node
answers TLS and plain HTTP on the same ports, and falls back to plain
for a server that doesn't answer a TLS handshake (never for one whose
certificate is wrong). Once all have it, take `plain` out, again one at
a time. Until then someone in the path can still make two nodes talk in
the clear.

### Servers

`servers` is where an agent finds the cluster. A server whose `advertise`
isn't among the running servers joins them: it catches up as a learner,
then votes. `nothing raft` lists them, `nothing raft add HOST:PORT` and
`nothing raft remove HOST:PORT` change them by hand (one change at a
time), and `tuning.serverGC` drops a server that stopped answering, never
going below three.

A server that has just started holds the objects of its last snapshot
until a leader tells it how far its log is committed. It answers reads
(objects, watches, the etcd gateway) with 503 until then, and callers go
to the next server; `nothing raft` shows it as `caught_up: false`. An
agent leaves aside a server that is behind what it last saw, and takes it
only after a minute with nothing newer.

### Pools

A `Pool` is a cloud group whose machines boot an agent with the pool's
`labels` (from the group's launch template or instance template). When a
service or job finds no node and a new machine would take it, the leader
raises the group's size, up to `max`. A node running nothing but
`every` work for `idle` is drained and its machine ended, down to `min`.
The keys sit in a Secret: `accessKeyId`, `secretAccessKey` (and
`sessionToken`) for AWS, `key` (a service account's JSON key) for GCP.
GCP can also take no Google key at all: `externalAccount`, an
`external_account` credential file for workload identity federation with
an `aws1` source, plus `accessKeyId`, `secretAccessKey` and `awsRegion`.
The AWS keys sign a `GetCallerIdentity` that Google's STS trades for a
token, and the service account in the file's impersonation URL is
borrowed.

```yaml
kind: Pool
name: aws-workers
spec:
  labels: {pool: aws}
  min: 0
  max: 2
  node: {arch: arm64, cpu: 2000, memory: 4096}  # what a new machine offers
  cooldown: 2m        # between changes
  idle: 10m
  drain: 5m           # a leaving node's instances get this long to stop
  boot: 10m           # a machine asked for counts as room this long
  instanceLabel: instance  # the node label with the cloud's instance ID
  aws: {region: us-east-1, group: workers, secret: aws-scaler}
  # gcp: {project: my-project, zone: us-central1-a, group: workers, secret: gcp-scaler}
```

With `servers: true` the machines are servers: one leaves Raft before its
machine ends, the leader's own is never picked, and `min` is at least 3.
An AWS scale-in ends the drained instance and lowers the group by one; a
machine that never joined in `boot` is given up by lowering the group's
size, and the cloud picks which goes.

### etcd for Patroni

With `etcd:` set, each server answers etcd's v3 JSON API (the one
Patroni's `etcd3` DCS uses) from a key-value space in Raft: ranges, puts,
deletes, transactions, leases, watches, the member list and user
authentication. Writes go to the leader, which also expires leases nobody
kept alive. Patroni's config:

```yaml
etcd3:
  hosts: [10.0.0.11:2379, 10.0.0.12:2379, 10.0.0.13:2379]
  username: patroni
  password: ...   # the Secret named in etcd.users
```

Only the JSON gateway is there, no gRPC, so `etcdctl` doesn't work; the
revision is the Raft index and there's no compaction call, the watch
history keeps the last 4096 changes.

## Objects

Unknown fields are errors, and `nothing check` reads files without a
cluster. `examples/` has a service behind the ingress with a secret
(`web.yaml`), a container on a volume (`registry.yaml`), a nightly backup
(`backup.yaml`) and one exporter per node (`node-exporter.yaml`).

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
nothing get instances -l team=web -w
nothing logs web-7f3a1           # one instance's log
nothing logs -f                  # follow every live instance
nothing logs -f -n 20 '^web-'    # the last 20 lines of each match, then follow
nothing top                     # htop for the cluster
nothing ui                      # move around the cluster, as k9s
nothing rollback service web
nothing node drain node2
nothing secret set web databaseURL < url.txt   # one value, the rest kept
```

`nothing logs` with an instance's name prints its log as it is. With a
regexp, or nothing, it prints every live instance's whose name matches
(`-a` finished ones too), each line after the instance's name. `-n N`
is the last N lines of each (all of it by default), `-f` keeps
following and takes in new instances as they start, `-run` picks a
sidecar.

`nothing top` shows every node's CPU and memory as meters, with a
sparkline of its recent CPU, its load, uptime and processes, then every live instance with the CPU,
resident memory and processes it uses on its node, refreshed every two
seconds (`-d`). Keys sort the list (`c` CPU, `m` memory, `n` name, `o`
node, `r` restarts), `a` shows finished instances too and `q` quits. Off
a terminal, or with `-n N`, it prints N screens and stops. Instance CPU
is a share of one CPU, as in htop. An exec run counts its process tree
and group; a containerd run counts the processes in its cgroup; Apple's
container runs in a VM the node can't see into, so it shows `-`. Linux
nodes read `/proc`; macOS nodes ask `ps`, `vm_stat` and sysctl.

`nothing ui [KIND [FILTER]]` is a live view to move around in, as k9s is
for Kubernetes: a list of one kind (instances unless you name one) that
changes as soon as the cluster does, through blocking queries, with the
cluster's leader, nodes and use above it. `:svc` (any kind, tab
completes) lists another, `/` filters as you type, `j` `k` and the
arrows move, Enter goes in (a service's, job's, route's or node's
instances, a schedule's jobs, an instance's log) and Esc comes back. `d`
shows an object's YAML with its history, `l` an instance's log as it
comes (`s` the next sidecar, `w` wraps, `/` searches), `ctrl-d` deletes
and `b` rolls back after asking, `c` `u` and `r` cordon, uncordon and
drain a node, `t` runs a schedule's job and `x` reveals a secret.
Instances and nodes have CPU and memory columns from `/v1/top`;
`N` `A` `C` `M` sort by name, age, CPU and memory. `?` lists the keys.
It needs no module past the standard library: the terminal is set raw
and drawn with escape codes.

A service or job:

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
  resources: {cpu: 250, memory: 128}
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

Each change of a spec is a new generation; `rollback` applies an earlier
one's spec as the next generation. A rollout with nowhere to surge to (a
fixed port or `spread: node` with the old instances on every node that
fits) replaces them in place instead, one at a time, whatever
`unavailable` says.

Placement never moves a running instance, with one exception: when every
replica of a service with `prefer` is ready and one runs off the
preferred nodes, and a preferred node has been ready for 5 minutes, an
extra instance starts there and the one elsewhere stops once it's ready.
That's at most once an hour unless a preferred node came back since, so
a service that likes a spot machine returns to it after a preemption.

## DNS

Every agent answers the cluster's zone on `127.0.0.1:5354`:
`web.nothing` is the nodes with a ready instance of `web`,
`_http._tcp.web.nothing` their SRV records, `pg-0.pg.nothing` one stable
instance, `node1.node.nothing` a node. A service with `roles` (probes
like `primary: {http: /primary, port: api}`) also gets `primary.pg.nothing`:
its ready instances whose probe passes, so clients find a database's
primary without a proxy. Point the host's resolver at it for
that zone only: `Domains=~nothing` and `DNS=127.0.0.1:5354` with
systemd-resolved, or `/etc/resolver/nothing` (`nameserver 127.0.0.1`,
`port 5354`) on macOS.

## The ingress

An agent with `ingress` serves HTTP on `listen` and sends a request whose
`Host` and path prefix match a `Route` to the route's service's ready
instances, round robin, trying the next for 5s when a dial fails
(requests without a body). A route with `backendTLS: SECRET` dials in TLS,
checking the instance's certificate for `serverName` (`SERVICE.nothing`)
under the secret's `ca`, and showing its `cert` and `key`.

## The API

Everything the CLI does is HTTP on port 4650 with `Authorization: Bearer
<token>`. Writes go to any server and are passed to the leader. Lists take
`?index=N&wait=30s` to block until something of that kind changes past N;
the answer's `X-Nothing-Index` is the next N.

| Endpoint | |
| --- | --- |
| `POST /v1/apply` (`?dry=1`, `?generation=N`) | YAML or JSON, all or nothing; with a generation, one object and only over that generation of it (409 otherwise, 0 for one that is not there yet) |
| `GET /v1/objects/{kind}` (`?selector=a=b`) | |
| `GET`, `DELETE /v1/objects/{kind}/{name}` | `?reveal=1` shows a secret's values |
| `POST /v1/objects/{kind}/{name}/rollback` (`?generation=N`) | |
| `POST /v1/schedules/{name}/run` | |
| `GET /v1/instances/{name}/logs` (`?run=&tail=BYTES&lines=N&follow=1`) | from the node, through the server |
| `POST /v1/nodes/{name}/spec` | cordon and drain |
| `GET /v1/top` | each node's CPU, memory, load and per-instance use, asked of every ready agent at once (`/v1/agent/top`); a node that doesn't answer in 3s has `error` |
| `GET /v1/status` | Raft |
| `GET /v1/metrics` | Prometheus text: `nothing_raft_*` (leader, peers, failure tolerance on the leader), `nothing_node_ready`, `nothing_instances` by owner and phase, `nothing_instance_restarts` per instance, `nothing_service_replicas`, `nothing_unplaced`, `nothing_job_phase` and `nothing_job_finished_timestamp_seconds` (by `name`, `schedule` and `phase`), `nothing_schedule_last_run_timestamp_seconds`, `nothing_pool_machines`, and with `tls` `nothing_tls_certificate_not_after_seconds`; scrape with the scrape token (`nothing token -scrape`) as a bearer token |
| `GET /v1/targets` | Prometheus HTTP service discovery: each server's `/v1/metrics` (job `nothing`, with `__scheme__` `https` when the cluster has `tls`, so the scraper needs the CA), and each ready instance of a service labelled `metrics: PORT` (plus `metricsPath: some/path` when it isn't `/metrics`), with `job` the service, `instance` the node and `role_ROLE` for its roles; `?nodes=PORT` adds every ready node as job `node` at `IP:PORT`, for node_exporter, with its labels as `label_KEY`, only those `nodeSelector=a=b,!c` matches when given |
| `POST /v1/raft/join`, `/v1/raft/remove` | `{"id":"host:port"}`, on the leader |
| `POST /v1/certificates` | `{"request":"PEM","days":N}`: a node's request signed by the CA in the Secret `cluster-ca` (`nothing cert issue`) |
| `POST /v1/kv`, `/v1/kv/keepalive` | the etcd gateway's writes, on the leader |
| `/v1/nodes/{name}/heartbeat`, `/status`, `/v1/watch` | the agents' side |

## Layout

| Path | |
| --- | --- |
| `cmd/nothing` | the CLI and `nothing agent` |
| `internal/spec` | the kinds, YAML parsing, validation, `${...}` |
| `internal/store` | the objects as Raft's state machine: versions, generations, history, watches |
| `internal/raft` | Raft: elections, replication, snapshots, the HTTP transport |
| `internal/ctrl` | the controllers: pure functions from the objects to writes |
| `internal/server` | the API, leader forwarding, the leader loop, sealed secrets, the etcd gateway, the pool actuator |
| `internal/cloud` | AWS Auto Scaling and GCP managed instance groups over REST |
| `internal/node` | the node agent: runtimes, files, fetches, probes, logs, usage |
| `internal/dns` | the cluster zone |
| `internal/ingress` | the HTTP router |
| `internal/agent` | the config and wiring them into one process |
| `internal/e2e` | whole clusters in one process over an in-memory network |
| `deploy/` | the zgap package |

## Security

Report a hole privately, as `SECURITY.md` says. It also lists what the
cluster token can do, which is everything.

## License

Apache License 2.0 (`LICENSE`), Copyright 2026 Zoxobit LLC. `NOTICE` lists
what's included from others. Contributions are welcome, under the same
license (its section 5).
