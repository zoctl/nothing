# Distributed builds

## Remote execution and a shared cache

Use [ci-executor.yaml](../examples/ci-executor.yaml) to run a private
[everything](https://github.com/zoctl/everything/blob/main/docs/remote.md)
Remote Execution API v2 server and two workers as Services. Nothing places
and restarts the processes. The build client resolves the graph and submits
individual actions. The server matches platforms, hands out work, stores
inputs and outputs by digest and shares cached results across jobs. No
source trees, action queues or build outputs go into Raft.

Use one trust domain. A writer can run code and publish results. A worker
can read inputs and forge outputs. Trust both machines, the client and the
entire history you build. Don't give unreviewed pull requests, forks or
other tenants access. The OS sandbox is not a VM. Keep deployment, signing
and cluster credentials off build accounts. Use a private network, not an
ingress Route. This is one server, not an HA queue: after losing it, rerun
the Workflow. Its cache can be discarded.

1. Set `build1`, `build2` and `192.168.10.10` in all three files to two
   node names and the first node's advertised private IP. Allow TCP 8980
   from those nodes. Use the same OS and architecture, with working OS
   sandboxes (on Linux, unprivileged user namespaces and cgroup v2).
   Install matching versions of `everything` at `/usr/local/bin/everything`.
2. Create separate unprivileged `ev-server` and `ev-client` accounts on
   the first node, `ev-worker` on both. Give the server and workers private
   writable `/var/cache/ev-server` and `/var/cache/ev-worker` respectively.
   Monitor disk use: `-size` and `-age` are periodic GC, not hard caps.
3. Provision `/var/lib/ev-build` outside the checkout, root-controlled.
   Generate keys on their own hosts. Give each `.key` only to its account.
   Use dedicated TLS roots, or pin self-signed non-CA leaves as below:

   | File | Where and what |
   | --- | --- |
   | `server.pem`, `server.key` | First node, serverAuth with IP SAN for the listener. Copy only `server.pem` to the second node. |
   | `worker.pem`, `worker.key` | Each worker, clientAuth, distinct CN `build` and `test` respectively. |
   | `client.pem`, `client.key` | First node, clientAuth, CN `ci`. |
   | `clients.pem` | First node, concatenate the three public clientAuth certificates. |
   | `users` | First node, the three lines below. Don't add a catch-all token. |

   ```text
   ci write cert
   build worker cert
   test worker cert
   ```

   Renew before expiry. Restart the server and workers after changing TLS
   material, then rerun the check. Never reuse the cluster CA or keys.

```sh
nothing check -f examples/ci-executor.yaml -f examples/ci-remote-check.yaml
nothing apply -f examples/ci-executor.yaml -f examples/ci-remote-check.yaml
nothing run ci-remote-check -f
```

A TCP probe only checks the listener. [ci-remote-check.yaml](../examples/ci-remote-check.yaml)
uses random input to force a cold build on `lane=build`, tests its output
on `lane=test`, then repeats with a fresh local cache. It requires both
remote actions and two remote hits. Check the Run outputs `execution` and
`cache`. If a lane is missing, check worker logs for certificate or sandbox
errors. Don't disable verification or the sandbox.

### Build a revision

Give `ev-client` Git and a read-only local mirror of trusted `main` at
`/srv/git/app.git`. Adapt `//:app` in [ci-remote.yaml](../examples/ci-remote.yaml).
`COMMIT` must be a full commit ID reachable from `main`.

```sh
nothing apply -f examples/ci-remote.yaml
nothing run ci-remote -i ref="$COMMIT" -f
```

Only the client checks out the revision. Both workers can run ordinary
matching actions. Set `platform = { lane = "test" }` or `lane = "build"`
in a target's platform to require a particular worker. `-remote-exec`
fails if the executor is unavailable, unlike `-remote-cache`. Targets
tagged `local` still execute on the client. Only after the build and tests
succeed does the job report the commit. The cache isn't an artifact archive;
use the [release Workflow](workflows.md) for packaging and promotion.

## Independent jobs without a server

[ci-distributed.yaml](../examples/ci-distributed.yaml) lets Nothing schedule
`everything build //:app` and `everything test //...` independently. This
splits jobs, not actions. It doesn't use REAPI or a shared cache.

Label one node `ci: build` and another `ci: test`. Both need an unprivileged
`builder` user, Git and `everything` on the job's `PATH`, and a readable
local mirror at `/srv/git/app.git`. Trust the whole history of `main`.
Use a project with all tools and inputs available offline.

```sh
nothing check -f examples/ci-distributed.yaml
nothing apply -f examples/ci-distributed.yaml
nothing run ci-distributed -i ref="$COMMIT" -f
```

Set `COMMIT` to a full commit ID on `main` in both mirrors. Each job clones
into its own instance directory and keeps its cache there. Leave `workspace`
off: a shared workspace pins both jobs to one node. `join` reports the
matching commit only if both jobs succeed. No build files cross nodes.

To try it offline as a non-root user with Git, `everything` and permission
to start its OS sandbox, run:

```sh
NOTHING_TEST_BUILD_TOOLS=1 go test ./internal/e2e -run '^TestBuildWorkflowDistributed$' -count=1
```

The test uses a temporary Git repository and two in-memory nodes. It checks
placement, a passing commit and a failing test that leaves `join` skipped.
