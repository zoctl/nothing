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

A Job takes `retries` (2), `backoff` (10s, doubling), `deadline` for each
try, `every` (once on each node that fits) and `priority`: pending jobs
are placed the highest priority first, so when room is short the
important ones get it. Priority never stops a running instance.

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
