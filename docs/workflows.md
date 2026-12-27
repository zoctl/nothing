# Workflows

A `Workflow` is jobs with `needs` between them, run as a whole. Each
start of one is a `Run`, which the cluster writes, and each job of a run
is a plain `Job` (`release-42-build-0`), so `logs`, `ui`, the metrics and
Pools work on it as on any other. `examples/workflow.yaml` has a release.

```yaml
kind: Workflow
name: release
spec:
  inputs: {ref: main}        # defaults; a run may set these and no others
  concurrency: forbid        # forbid (default), replace, allow, queue
  keep: 10                   # finished runs kept (10)
  keepFor: 24h               # and none longer than this after it ended
  deadline: 1h               # for the whole run
  workspace: false           # one node, one shared directory (below)
  jobs:
    version:
      run:
        exec: sh -c 'echo tag=${inputs.ref}-1 >> "$NOTHING_OUTPUT"'
    build:
      needs: [version]
      matrix: {arch: [amd64, arm64]}
      parallel: 1              # of the matrix at once (all when 0)
      run: {exec: 'make ARCH=${matrix.arch} TAG=${jobs.version.outputs.tag}'}
    approve: {needs: [build], wait: approval}   # or a duration: wait: 10m
    ship:
      needs: [approve]
      if: inputs.ref=main
      run: {exec: ./ship}
    tell:
      needs: [ship]
      when: always             # success (default), failure, always
      run: {exec: ./tell}
```

A job is a Job's spec (except `maintenance`, which runs outside workflows)
with `run`, `retries`, `backoff`, `deadline`, `placement`, `files`, `volumes`, ... plus:

| Field | |
| --- | --- |
| `needs` | the jobs it starts after; a cycle is an error |
| `when` | `success` runs it when every need succeeded, `failure` when one failed, `always` once they've all ended |
| `if` | a selector over the run's values: `inputs.ref=main`, `jobs.lint.outputs.skip` (it's set), `!jobs.lint.outputs.skip` (it isn't); false skips the job, and a job that needs it then runs only with `when: always` |
| `matrix` | one Job per combination, `parallel` of them at once; the job succeeds when all do |
| `every` | run on each matching node; without a matrix `parallel` bounds concurrent nodes ([Jobs](objects.md)) |
| `wait` | runs nothing: `approval` waits for `nothing approve`, a duration waits that long |

A job's `${...}` takes `inputs.NAME`, `run.name`, `run.number`,
`run.time`, `workflow.name`, `matrix.KEY` and
`jobs.JOB.outputs.KEY` of a job it needs, on top of what a Job takes
(`docs/objects.md`). Those are filled in when the job starts, so a name
that isn't one is an error at apply. Each run gets
`NOTHING_WORKFLOW`, `NOTHING_WORKFLOW_RUN` and `NOTHING_WORKFLOW_JOB`.

Outputs are `key=value` lines a job writes to the file in
`$NOTHING_OUTPUT`, up to 32 KiB; blank lines and `#` lines are skipped and
a later key wins. They're read when the job succeeds, from its last try.
More than 32 KiB, or a line without `=`, fails the job.

A run ends `succeeded` when every job succeeded or was skipped, `failed`
when one failed (the rest that can't run are skipped; `when: failure` and
`always` jobs still run), and `cancelled` by `nothing cancel` or the
deadline. A run's copy of the jobs is taken when it starts: applying the
workflow again changes the next run, not one that's going.

`concurrency` uses a Schedule's words. `forbid` refuses a second run while
one goes (409, or a skipped cron), `replace` cancels the one going,
`allow` runs both and `queue` keeps the new one `pending` until the one
before it ends. Deleting a workflow deletes its runs, and a run its jobs.
`keep` is how many finished runs stay, the newest; `keepFor` removes
one that long after it ended as well. Either takes its Jobs and logs
with it.

## Reuse a workflow

For several independently named Workflows with the same jobs, replace
`name` with `variants` in a YAML file. For example, `suites.yaml`:

```yaml
kind: Workflow
variants:
  test-all: {}
  test-ui: {suite: ui}
spec:
  inputs: {suite: all}
  jobs:
    test:
      run: {exec: ./check, args: ["${inputs.suite}"], dir: /srv/app}
```

```sh
nothing check -f suites.yaml
nothing apply -dry -f suites.yaml
nothing apply -f suites.yaml
nothing run test-ui -f
```

The CLI expands this into `Workflow/test-all` and `Workflow/test-ui`
in name order. Each gets the same labels and spec except for the input
defaults. `{}` keeps them all. Override only declared inputs, with
strings, numbers or booleans. Run callers can still override them, so
never use a default to restrict a run token to one deployment target.
Use separate arguments or environment variables, not shell interpolation,
for untrusted inputs.

Each Workflow has its own concurrency limit, run tokens and history.
Reapplying the file changes future runs, not runs already started.
`delete -f` targets every name in the file. Removing one name from the
file doesn't delete it on ordinary apply. [Git sync](cli.md#git-sync)
sees each name separately and refuses to write with an orphan.

Use 1 to 64 names per document. The shared spec and each expanded spec
must fit in 256 KiB. Expanded variants together are limited to 8 MiB
across the files read at once. The complete apply request must also fit
in 8 MiB. Nothing fetches or stores a template. For the JSON API send
the individual Workflows, not `variants`.

## A job queue

A workflow with `concurrency: queue` is a queue: each run is an item,
its inputs the item's data. `examples/queue.yaml` has one.

```yaml
kind: Workflow
name: thumbs
spec:
  inputs: {image: ""}
  concurrency: queue
  parallel: 8                # runs at once (1)
  dedup: active              # a key comes to its run while pending or running; pending: only while pending
  keep: 1000
  keepFor: 24h
  jobs:
    resize:
      retries: 3
      resources: {cpu: 500, memory: 256}
      run: {exec: './resize "${inputs.image}"'}
```

```sh
nothing run thumbs -i image=a.png -k a.png -p 5   # Run/thumbs-7 created
nothing run thumbs -i image=a.png -k a.png        # Run/thumbs-7 unchanged, it has the key a.png
nothing get wf thumbs                             # pending and running counts
nothing get runs -l workflow=thumbs
nothing cancel thumbs-7                           # take one out, or stop it
nothing delete runs -l workflow=thumbs            # clear them all out, logs and all
```

- `parallel` runs go at once. The rest wait `pending`, the highest
  `priority` first (`-p`, any integer, 0 by default), then the oldest.
  A run of higher priority doesn't stop one going.
- A start with a `key` (`-k`, up to 256 bytes) whose run is still
  pending or running comes to that run and makes none: the answer has
  `"existing": true`. Once the run ends, the key starts a new one. With
  `dedup: pending` a key only comes to a run that hasn't started, so an
  item that changed while it was being worked on runs again after.
  Starts with one key that race make one run. A start with a higher
  priority than its pending run raises the run's.
- A run's priority is added to each of its Jobs' `priority`, so when
  nodes are short the queue's important items get placed first, before
  other pending Jobs of lower priority. Pools grow for jobs that wait.
- A run moves to `running` within a controller tick (1s) of a place
  opening. Every run is an object in Raft, so a queue suits up to a few
  thousand items kept around: set `keep` and `keepFor` to what you want
  to look back on.

Over the API, a producer holding the run token
(`nothing token -run thumbs`) posts
`{"inputs":{"image":"a.png"},"key":"a.png","priority":5}` to
`/v1/workflows/thumbs/run`, or `?input.image=a.png&key=a.png&priority=5`.

With `workspace: true` every job of a run goes on the node its first job
got, and they share a directory there, `$NOTHING_WORKSPACE` and
`${workspace}` (`/nothing/workspace` in a container). Losing the node
fails the run. Deleting the jobs or [agent gc](cluster.md) can remove
the files even while you still have the run's status. `rerun -failed`
runs every job again for a workflow with a workspace.

For a disposable builder, upgrade all servers and agents first, then set
both `workspace: true` and `dedicatedWorker: true` on the Workflow. Use
ordinary jobs, not `every: true`. Set a Run deadline that includes setup
and approval waits. Once the Run is `running`, [provision its worker](cli.md#provision-a-disposable-worker).
Jobs wait for that worker even when shared nodes match. They won't grow a
Pool. Job selectors and resource requirements still have to match. Reruns
copy the original policy but need a new worker.

Publish artifacts before the Run ends. The worker then loses the assignments
that keep its workspace and logs on disk. For the build example, [require an
artifact mirror](#build-and-package) before using disposable workers. To manage
a worker manually without a claim, omit `dedicatedWorker` and follow
[one-run workers](cluster.md#one-run-workers).

## Starting one

```sh
nothing run release -i ref=v1.2 -f    # start it, follow its logs, exit 1 if it fails
nothing get runs
nothing get run release-42            # each job: phase, tries, node, how long
nothing logs -a '^release-42-'
nothing approve release-42 approve
nothing cancel release-42             # the jobs stop, their logs stay
nothing rerun -failed release-42      # release-43, the jobs that succeeded kept as they ended
```

A Schedule with `workflow:` and `inputs:` in place of `job:` starts a run
on its cron; the workflow's `concurrency` and `keep` hold, not the
schedule's.

For Git hooks prefer [push grants](#push-grants). For other automation,
`nothing token -run release` prints a permanent run token. It can start runs of `release` and check its own permissions with
[`nothing auth can-i run workflow/release`](cli.md#check-permissions):

```sh
curl -fsS -X POST -H "Authorization: Bearer $RUN_TOKEN" \
  "https://10.0.0.11:4650/v1/workflows/release/run?input.ref=v1.2"
```

It's made from the cluster token, as the scrape token is, so a new
cluster token changes it.

`nothing_workflow_last_success_timestamp_seconds{workflow}` is the metric
to alert on; `docs/api.md` has the rest.

### Delegate one start

For a single release, use a [named promoter](api.md#named-promoters)
instead of a permanent run token. Upgrade all servers and [finish switching
to TLS](tls.md#switch-a-running-cluster) first. As an administrator, review
`nothing get workflow release -o json`, including its jobs and default inputs.
Use the `uid` and `version` you just read, not the spec generation or values
supplied by the job. Mint locally with shell tracing off:

```sh
approval=$(nothing promoter mint -run workflow/release/7/20 -ttl 5m builder)
```

Minting doesn't contact a server. The [name and lifetime limits](cli.md#delegate-one-promotion)
apply. Deliver the credential privately. On the receiving side set it as
`NOTHING_TOKEN`, configure the CA and only HTTPS addresses, then run:

```sh
nothing auth can-i run workflow/release/7/20 &&
  nothing run release -uid 7 -version 20
```

The permission check doesn't read the Workflow or tell you if the grant
is spent. The start requires the exact UID and version, uses the defaults
and takes no other flags. It won't cancel a Run for `concurrency: replace`,
fall back to a Schedule or grant access to logs or approval jobs. It pins
the Workflow, not a moving Git branch, image tag, Config or Secret.

Creating the Run changes the Workflow version in the same write. Even two
grants for the same version can start at most one Run. Any intervening write
invalidates both. A lost reply followed by a retry can look like a conflict.
Have the administrator check the Runs and [events](api.md#cluster-events)
before issuing another grant. The Run's `created` event identifies the
credential, not the person who used it.

## Build and package

[examples/ci.yaml](../examples/ci.yaml) takes the `ref` from either
push hook below. It checks out the full commit ID only if it's on the
fixed repository's `main` history. A newer push won't change which
commit it builds. A force push that removes it can fail checkout.

```sh
nothing apply -f examples/ci.yaml
nothing run build -i ref="$(git -C app rev-parse HEAD)" -f  # app is a checkout of the app repository
```

- Use a dedicated `ci: app` node with an unprivileged `builder` user,
  read access to `/srv/git/app.git`, a private writable cache at
  `/var/cache/app-build` and a `0700` artifact store at `/var/lib/app-artifacts`
  owned by `builder`. Install `nothing`, Git, `sha256sum`,
  [everything](https://github.com/zoctl/everything) and
  [zgap](https://github.com/zoctl/zgap) on the node's `PATH`.
  Protect `main` and trust its whole history. Both push grants and run
  tokens can select older commits. Don't share this worker, its credentials or its cache
  with untrusted builds.
- Adapt `//:app` to the target to ship. `everything test //...` has to
  pass before `everything build //:app`. Put `zgap.yaml` in the app
  repository's root and take its files from the build outputs, for
  example `from: .everything/out/app`. Use a package OS and architecture
  that match the outputs.
- To run an executor, two sandboxed workers and a shared cache as Services,
  or split independent jobs without a server, see [distributed builds](ci-distributed.md).
- `EVERYTHING_CACHE` keeps action results, toolchains and module caches
  across checkouts on that node. For distributed builds, add
  `EVERYTHING_REMOTE_EXEC: grpcs://build.example.com:443` and
  `EVERYTHING_REMOTE_TOKEN: "${secret.ci.build}"` to `&cache` for both
  jobs. Use a dedicated `write` credential and trusted workers. See
  [everything's remote setup](https://github.com/zoctl/everything/blob/main/docs/remote.md).
- `zgap create` and `zgap verify` leave `app.zgap` in the workspace.
  The `archive` job copies it out before the run ends. Keep the
  `package` job's `sha256` output to retrieve it after run history expires.
  The example doesn't deploy or give builds access to deployment credentials.

The example defaults to storage on a persistent worker. For disposable
workers, install a `nothing` CLI with `artifact put -mirror` on each worker.
Mount persistent storage at `/mnt/ci` and provision `/mnt/ci/app-artifacts`
on that volume as a private `0700` directory owned by `builder`. Leave that
subdirectory absent on the underlying disk. In your copy of `ci.yaml`,
uncomment the `-mirror, /mnt/ci/app-artifacts,` line in `archive` before
applying. Keep this path fixed in the Workflow, not a Run input. A missing
or failed mirror now fails `archive` and the Run. `dedicatedWorker` alone
doesn't enable mirroring.

After the worker is gone, mount the volume on a trusted machine and use
`nothing artifact get -dir /mnt/ci/app-artifacts "$sum" restored.zgap` with
the saved digest. See [local artifacts](#local-artifacts) for filesystem
requirements and retention.

## Stage a build

`nothing stage` connects a retained workspace Run to a [staged Route](network.md#stage-a-canary).
Use the cluster token over verified HTTPS on a separate operator machine.
Upgrade the CLI, servers and ingress agents first. A run token can't stage.

By default the Workflow is `build`. For a variant, pass the same
[selection](api.md#stage-build-selection) to `statement`, `publish`,
`prepare` and `attach`, including approval requests. For example:

```sh
-workflow build-prod -jobs clone,verify,compile,pack,save -migration migrate
```

The five jobs replace the defaults below in order. `-migration` can also
be used alone. It requires a separate successful job in the same Run
before preparing or attaching a candidate. Review what the job ran.
Staging doesn't run a migration or undo one on rollback. Sign the v2
statement with those options to bind the selection to a package.

1. Review the full commit, the Run's workflow generation and job definitions,
   and the `package` digest. The server checks the exact `ref` and success
   of `checkout`, `test`, `build`, `package` and `archive` in a successful
   workspace Run. Job names and a digest aren't proof of provenance. Trust
   the builder and the package, including any deploy actions.
2. Retrieve the [artifact](#local-artifacts) and publish it at
   `https://files.example.com/SHA256.zgap` using the lowercase digest.
   Use [`stage publish`](#publish-a-signed-package) for signed packages on
   a local file server or arrange publication separately. Keep the package
   available for restarts. The Service fetches without credentials and
   checks the digest. The plan doesn't check the host or file.
3. Use a permanent primary Service with a readiness probe, fixed replica
   count and port `http`. The Route name can have up to 24 characters.
   Use a primary-only HTTP Route outside Git, sets and previews, without
   backend TLS, with `limits.backendTimeout` from `500ms` to `2m`.
4. Label dedicated exec nodes `release: web` for Route `web`. Install
   `zgap` on the exec PATH and create an unprivileged `release` account.
   The package must accept `DIR` and install an executable `${DIR}/app`
   under the instance directory on each start. It must listen on `PORT_HTTP`
   and pass a functional readiness check at `/verify` every five seconds.
   Preparing starts code and makes it discoverable even before attachment.

```sh
# Set commit to the reviewed full Git ID. Keep the Run through both approvals.
set -- -run build-7 -commit "$commit" -route web -host files.example.com
# With stageSigner, add the same -signature to all four commands (below).
nothing stage prepare "$@"
# Review serviceSpec, the digest and primary revision. Use this plan's approval.
nothing stage prepare "$@" -approve PREPARE_PLAN
# Check the new Service UID, logs and readiness before routing traffic.
nothing stage attach "$@" -ingress edge1,edge2 -progress-deadline 30m
# Check candidateUID against the prepare result. Review the Route and gates.
nothing stage attach "$@" -ingress edge1,edge2 -progress-deadline 30m -approve ATTACH_PLAN
```

Each approval lasts five minutes at most on the same leader. On conflict,
expiry or an uncertain reply, inspect the Service and Route before replanning.
Attach requires the original generated spec at generation one. It arms the
Route, not an immediate promotion. Once both pools and the listed ingresses
are ready, the canary gets 5%. Review `nothing get routes` and [promote](cli.md#promote-a-route)
with the displayed version for 100%. At each weight the [HTTP gate](network.md#check-http-traffic-before-promotion)
needs two minutes and 100 canary requests, at most 1% errors and p99 at
most 500ms.

`-progress-deadline` is optional and only for `attach`. It must exceed the
four minutes of observation. The clock starts when the leader arms the
approved Route, not at preview. Allow time for readiness, enough traffic and
manual promotion. If the plan runs out of time, the leader [rolls traffic
back](network.md#check-http-traffic-before-promotion) when the primary is
ready. Without the flag, too little traffic can hold even at 100%.

Use `nothing canary check` with the exact `check` value returned by attach
before finishing the Route. A rollback changes traffic, not data. Remove
unused Services manually.

### Require a signed package statement

Use this when someone other than the build worker can verify what was
built. The signer needs the reviewed Run, commit and package, not the
cluster token. Use a separate Ed25519 key per cluster and source repository.
Keep the private key away from jobs, workers and servers. For example,
in a new private directory on a trusted signing host with OpenSSL 3 or later:

```sh
umask 077
openssl genpkey -algorithm ED25519 -out signer.pem
openssl pkey -in signer.pem -pubout -out signer.pub
openssl pkey -pubin -in signer.pub -outform DER | openssl base64 -A
```

Set `stageSigner: {publicKey: "BASE64"}` to that last command's output
on every server. Use TLS without `plain`. Stop staging during rollout or
key rotation: the leader's setting applies. Omitting `stageSigner` keeps
unsigned staging and rejects requests with a signature.

Check the source, build instructions and package independently, for
example by rebuilding and comparing bytes. `statement` reads a local
file and hashes it without running it or contacting a server. Supply the
Run's `uid` and its **spec** field `generation` (the Workflow generation).
Inspect the statement before signing it, including the host and Route.

```sh
nothing stage statement -run build-7 -uid 12 -generation 3 -commit "$commit" \
  -host files.example.com -route web app.zgap > statement
cat statement
openssl pkeyutl -sign -inkey signer.pem -rawin -in statement -out signature
```

Keep the statement, signature and reviewed Run with the package. Anyone
with the trusted public key can regenerate the statement from their copy
of the package and verify the signature offline:

```sh
openssl pkeyutl -verify -pubin -inkey signer.pub -rawin -in statement -sigfile signature
```

On the operator machine, after `set --` above and before `prepare`, run
`set -- "$@" -signature "$(openssl base64 -A -in signature)"`. The leader
rebuilds the statement from the live Run and request for every preview
and approval. The signature covers the Run name and UID, Workflow generation,
commit, package SHA-256, host and Route name. It has no expiry. It doesn't
cover ingress selection or live Route state, replace either approval,
prove how the worker built the file or restrict direct `apply` writes.

### Publish a signed package

On the file server, pin `public_key` to the trusted `stageSigner.publicKey`
from the operator, not a value supplied with the build. Copy the reviewed
package and signature there, outside the served tree. Check that the host,
Route, Run and commit are the ones you intend to publish. No cluster token,
private key or running agent is needed.

```sh
nothing stage publish -run build-7 -uid 12 -generation 3 -commit "$commit" \
  -host files.example.com -route web -public-key "$public_key" \
  -signature "$(openssl base64 -A -in signature)" -dir /srv/releases/www app.zgap
```

- Serve only `/srv/releases/www` over HTTPS, without directory listings or
  script execution. Use a dedicated publishing account. Keep the absolute
  root and its parent on the same local filesystem with hard links. Both
  directories must already exist, writable by the publisher but not group
  or other, with no symlinks at either path. Protect all ancestors from
  untrusted writers. Keep the builder away from this account and directory.
- The command copies a nonempty regular file into a private directory
  beside the root. It verifies the signed statement against the copy, then
  links it as `SHA256.zgap` with mode `0444`. Publish only packages safe
  for anyone with read access. It won't overwrite a name, even on retry.
  After an interruption, check the destination digest and look for leftover
  `.stage-*` directories in the parent.
- Compare the printed URL's digest with the reviewed Run before `prepare`.
  The command doesn't contact the host, check the Run, inspect or execute
  package contents, authorize deployment or remove old packages.

### Delegate a signed stage action

An operator with the cluster token previews and reviews `prepare` as above.
With `stageSigner`, the plan also has a `deployment` digest. Take it from
that preview, not from a build job. On the operator machine:

```sh
grant=$(nothing promoter mint -stage "$deployment" -ttl 2m deployer)
```

Give the deployer the grant securely, the reviewed arguments (including
`-signature`), `deployment` and `approval`. Keep the grant out of logs,
arguments and the build environment. The deployer uses verified HTTPS:

```sh
NOTHING_TOKEN="$grant" nothing auth can-i stage "$deployment" &&
  NOTHING_TOKEN="$grant" nothing stage prepare "$@" -approve "$approval"
unset grant
```

The grant signs the exact request including its approval. It can't preview,
change arguments, promote traffic or run `apply`. A signed prepare also
expires on **any** Service write, including status, so deleting a candidate
can't revive an old grant. On conflict review a fresh preview. After
checking readiness, repeat with the `attach` preview, a new grant and the
same `-ingress` list and `-progress-deadline` (if set) you reviewed. The
attach approval and grant bind both, not the package signature.
`tuning.audit` records `promoter/deployer`
for both writes. The write requires both a current approval and an unexpired
credential. `can-i` checks the credential, not the approval.

## Local artifacts

`nothing artifact` stores regular files by SHA-256 outside the workspace
and the action cache. It doesn't contact the cluster. Use a dedicated
private directory on a trusted local disk with room for a temporary copy.
For example, as `builder` on the build node, with the store already made:

```sh
store=/var/lib/app-artifacts
sum=$(nothing artifact put -dir "$store" app.zgap)
nothing artifact ls -dir "$store"
nothing artifact get -dir "$store" "$sum" restored.zgap
nothing artifact gc -dir "$store" -older 720h          # preview
nothing artifact gc -dir "$store" -older 720h -apply   # delete
```

- `put` prints the digest. Add `-sha256 HEX` before the filename to
  require a match before publishing, as the `archive` job does with
  `${jobs.package.outputs.sha256}`. Another put of the same content
  replaces the stored copy and restarts its retention period.
- `put -mirror DIR` locks both existing private stores before writing. It
  copies the local artifact to the second store, checking the bytes against
  the local digest, and prints that digest once both writes are synced. A
  retry refreshes both copies. A corrupt mirror entry fails the put instead
  of being replaced. Inspect it before retrying. The two writes aren't one
  transaction: a failure can leave a local copy or even both copies.
- `get` checks the bytes against the full lowercase digest before
  creating a private file at a new path. It won't overwrite a file or
  restore permissions. Keep the expected digest somewhere you trust:
  matching bytes don't establish who built them.
- `ls` lists digest, bytes and modification time (UTC), not a verification.
  `gc` shows only entries older than the positive duration. `-apply`
  selects again at execution time and deletes those entries. A read
  doesn't reset their age. There are no pins, even for runs waiting
  for approval. Run `gc` separately on each store and allow time for
  approval, release and recovery when choosing each cutoff. An interruption
  can leave a partial deletion or a temporary `.artifact-*` file.
- All four commands take an exclusive directory lock and fail if busy.
  Use distinct stores on trusted filesystems with working directory locks,
  atomic rename and file and directory sync. The CLI rejects the same directory
  but can't tell whether a volume is mounted, durable or on a separate disk.
  Verify the mount before starting the worker and keep it stable through the
  Run. The CLI doesn't mount, provision or continuously replicate storage.
- Keep both stores and their parents under trusted control, separate from
  credentials and backups. Anyone running as the builder can read, change
  or delete both copies. Don't share a mirror across trust boundaries.
  Keep independent backups and publish releases outside the builder's reach.

## Push grants

For either push hook, give each repository its own Workflow and hook
identity. Upgrade the CLI and all servers first. Require TLS without
`plain`, `tuning.audit: true` and [operator roles](cluster.md#operator-roles)
on every server. Bind the hook account to just `push/build`, not `run/build`.

As an administrator, review `nothing get workflow build -o json`, including
its jobs, defaults and worker privileges. Use its `uid` and `generation`
(not `version`, which changes on every start). With shell tracing off,
mint locally using the cluster token:

```sh
push=$(nothing hook mint -ttl 1h workflow/build/7/2 git-app)
NOTHING_TOKEN="$push" nothing auth can-i push workflow/build
```

Minting doesn't check the Workflow or role. The permission check tests the
server's policy, not the current UID or generation. Deliver `push` privately
as `NOTHING_RUN_TOKEN` and unset the local variable. Renew before expiry
(default one hour, whole seconds from 1s to 24h). Restart `nothing hook`
with the new environment, keeping its replay directory. A spec change or
replacement requires a new review and grant. Remove the binding or revoke
the token digest on every server to stop new starts. Existing Runs continue.

Each start sets only `ref` to a full Git object ID. The server uses the
other defaults, priority zero and key `git:ID` for both hooks. Normal
Workflow deduplication applies, not permanent replay protection. A grant
can't raise another Run's priority or cancel it with `concurrency: replace`.
Writes appear in the audit trail as `push/git-app`.

The credential holder can submit **any** commit ID repeatedly. The server
doesn't authenticate Git events or check branch membership. Use a fixed
repository and verify ancestry in trusted code before running a checkout.
The grant doesn't pin external dependencies, Secrets or worker state.

Both hooks still accept `nothing token -run build` in `NOTHING_RUN_TOKEN`.
That legacy token doesn't expire, follows the name across replacements and
allows arbitrary declared inputs and priority. The GitHub hook sends no
key with a legacy token. Neither hook retries a refused grant as a run token.

## Git post-receive hook

On a Git server you control, use the repository's `hooks/post-receive`
to start a Workflow on a push. For example, with `nothing` on the hook's
trusted `PATH` and credentials in its environment:

```sh
#!/bin/sh
exec nothing post-receive -branch main -workflow build
```

- Keep the executable hook outside the pushed tree. Use a dedicated
  repository account and a protected branch. Anyone who can push there
  can run code with the build's privileges. Don't accept environment
  settings from pushers. The hook trusts its stdin, not a remote webhook.
- Set `NOTHING_ADDR` to one HTTPS server, `NOTHING_CACERT` to its CA file
  if needed and `NOTHING_RUN_TOKEN` to a [push grant](#push-grants)
  from a trusted machine. Keep credentials out of arguments and
  logs. Leave `NOTHING_TOKEN` unset. No agent config or listener is used.
- Declare `inputs: {ref: ""}`. Check out `${inputs.ref}` from a fixed
  repository. Use `concurrency: queue` if pushes can overlap. Only the new
  commit ID goes into `ref`. The run key is `git:ID`, subject to the usual
  Workflow deduplication. It doesn't prevent a new run after one finishes.

Git supplies `old-id new-id full-ref` lines. The hook reads the whole
push (up to 1 MiB, 40 or 64 lowercase hex digits per ID) before one POST.
`-branch` takes a short name like `main` or `release/stable`, not a glob
or `refs/heads/main`. Tags, other branches and deletions start nothing.
Malformed input or two updates for the selected branch fail the hook.

The push has already succeeded. The hook gives the server four seconds,
doesn't retry or follow redirects and returns no server output to the
pusher. On failure, check `nothing get runs -l workflow=build` before
starting a missed run manually.

Both push hooks check that the cluster replied with a run name for the
configured Workflow. A successful HTTP status alone isn't enough.

## GitHub push hook

`nothing hook` runs separately from the agent. It starts one Workflow on
pushes to one branch. Declare `inputs: {ref: ""}` in the Workflow and
check out `${inputs.ref}` from a fixed repository. This is the pushed
commit, not the branch name. Protect the branch: anyone who can push to
it can run that code with the job's privileges.

```sh
nothing hook -socket /run/hook/github.sock -state /var/lib/hook \
  -repo org/project -branch main -workflow build
```

- Run as a dedicated user, with a trusted proxy group and umask 0077.
  Create the socket directory (0750, proxy group) and a persistent state
  directory (0700, one per hook) owned by that user. Use absolute paths.
  The socket is 0660. The hook opens no TCP listener. With systemd, use
  `RuntimeDirectory=hook` and `RuntimeDirectoryMode=0750` so a crash leaves
  no stale socket on restart. Keep `-state` outside the runtime directory.
- Set `NOTHING_ADDR` to one HTTPS server, e.g. `https://10.0.0.11:4650`,
  and `NOTHING_CACERT` to the CA file if needed. On a trusted machine,
  capture a [push grant](#push-grants) directly into the service's secret
  store as `NOTHING_RUN_TOKEN`. Use a separate random `NOTHING_HOOK_SECRET`
  of at least 32 bytes. Keep both out of arguments and logs. Leave
  `NOTHING_TOKEN` and `NOTHING_PREVIEW_TOKEN` unset. The hook never reads
  the agent config.
- Forward only `POST /github` from an external HTTPS proxy. Rate limit
  there, cap the body at 1 MiB and preserve the exact bytes, content type,
  `X-GitHub-Event` and `X-Hub-Signature-256`. Don't log bodies or signatures.
  In GitHub configure a repository webhook for push events only, with
  `application/json`, the same webhook secret and TLS verification on.
  The setup `ping` is not a push and gets 400.

The hook checks HMAC-SHA256 over the raw body, `repository.full_name` and
`refs/heads/BRANCH` (both exact, case sensitive). It rejects deletions,
tags and any `after` other than a nonzero 40-digit lowercase hex SHA.
Only that SHA goes to the cluster as `ref`. Keep clocks in sync: the signed
`repository.pushed_at` (Unix seconds) must be no more than five minutes
old or one minute ahead. The request has four seconds to arrive and the
run API has four seconds to answer.

A 202 means the cluster accepted the start. The hook claims each signed
body once, even across restarts, with an empty file named by its SHA-256
in `-state`. Changing the unsigned delivery ID can't bypass this check.
Prune files older than a day. A duplicate gets 409. A 502 means the start
failed or its outcome is unknown. The hook doesn't follow redirects, retry
or remove the claim. Check `nothing get runs -l workflow=build` before
starting a missed run by hand.

## GitHub commit status

Report one Run from a trusted machine, not from the hook or a build.
Use a dedicated Workflow that checks out `inputs.ref` from a fixed
repository, as in [the build example](#build-and-package). Set `sha` to
that push's full 40-digit lowercase commit ID, independently of the Run.
Check that the Workflow generation and repository match what you expect.

```sh
nothing get run build-7 -o json | nothing commit-status \
  -repo org/app -workflow build -require archive -sha "$sha"
```

This prints a JSON preview without contacting GitHub. Review `status`,
`repo`, `sha`, `run`, `uid`, `version` and `workflowGeneration`. To send it,
repeat with `-approve` and the preview's `approval` digest. Use separate
process environments: only the reader gets cluster credentials. Transfer
one fresh export privately to the reporter as `run.json`. On the reporter,
set `NOTHING_GITHUB_STATUS_TOKEN` and leave `NOTHING_TOKEN`, `NOTHING_RUN_TOKEN`,
`NOTHING_HOOK_SECRET` and `NOTHING_GITHUB_PR_TOKEN` unset:

```sh
nothing commit-status -repo org/app -workflow build -require archive \
  -sha "$sha" -approve "$approval" < run.json
```

- Give the reporter a fine-grained or GitHub App installation token with
  Commit statuses write access only on that repository. Don't pass it on
  the command line or give it to the builder. The reporter accepts one Run
  JSON up to 8 MiB. Never use a build artifact as input: the export isn't
  signed and can include private data. The digest checks the preview, not
  its source. A changed Run version needs a new preview.
- The context is `nothing/WORKFLOW/JOB`. Pending and running map to
  `pending`, failed to `failure` and cancelled to `error`. A successful
  Run gets `success` only when the required job succeeded. If it was
  skipped the status is `error`. A wait isn't a build job. The description
  names the Run and outcome, never job output or failure text.
- Each approval sends one POST to `api.github.com` with a ten-second
  timeout, no redirects or retries. Check the commit before retrying an
  uncertain result. There's no polling, deduplication or check for a newer
  run on the same SHA. Send updates in order: an old export can replace a
  newer status for that context.

## Pull request previews

Run a trusted HTTP image temporarily on a dedicated preview cluster. Use
`nothing preview` directly or [arm a GitHub hook](#github-pull-request-hook)
for one reviewed commit. Neither looks up a PR, builds an image, checks a
Run or deletes anything when the PR closes. Verify the image digest and
its source before approving. Never give a build the cluster token or run
untrusted contributions here: containerd uses host networking. A non-root
user and resource limits aren't a sandbox.

Upgrade all servers, workers and ingress supervisors first. Older versions
can lose expiry information or route by name alone. Keep clocks in sync.
Label dedicated Linux containerd workers `preview: web`. A matching Pool
can grow to meet demand. Set up wildcard DNS, TLS and access control for
`*.preview.example.com` outside nothing. Keep the domain separate from
production cookies and restrict direct access to ingress and worker ports.

```sh
# Set image to registry.example.com/team/web@sha256:<64 lowercase hex digits>.
nothing preview -app web -pr 42 -image "$image" -domain preview.example.com -ttl 2h
```

This prints a JSON plan offline. Use a lowercase app DNS label (up to 20
characters), PR number 1 through 999999999, dotted domain and registry
names without ports, and a lowercase repository path without a tag.
`-ttl` defaults to 1h and accepts 1m through 24h. Review the Service,
Route and lifetime. Check the target cluster separately: `approval` covers
that plan, not the destination. To create it, use the cluster token over
HTTPS and repeat with the digest from the plan:

```sh
nothing preview -app web -pr 42 -image "$image" -domain preview.example.com -ttl 2h \
  -approve "$approval"
```

- The CLI sends one request to the first configured server. Check the
  cluster before retrying an uncertain result. The digest isn't a secret
  or a one-time code. It works again after cleanup.
- The Service and Route share the name `pr-42-web-` plus the first 12
  image digest characters. The Route serves `/` at `NAME.preview.example.com`.
  Creation is atomic. It refuses occupied names, leftover Service instances
  and existing Routes using that host or pointing to that Service. It
  doesn't reserve the hostname against later changes by other operators.
- The reply gives the name, shared UID and `previewUntil`, not readiness.
  One replica runs as `65534:65534` with a dynamic `PORT`. Listen on that
  port on the worker network. Readiness is TCP only. The Service reserves
  250 millicores and 256 MiB, with caps of 500 millicores and 256 MiB where
  enforced. Its partition stop delay is 1m.
- The lifetime starts at creation, not readiness. You can't renew or apply
  over the objects. At expiry the leader removes them and requests instance
  shutdown. Quorum, watch delays and clock skew can delay cleanup.
  [Ingress](network.md#the-ingress) checks expiry locally. This isn't a
  hard deadline on running processes or streams.

### GitHub pull request hook

Use a separate process, user, webhook secret, socket and state directory
from the [push hook](#github-push-hook). Follow its directory, proxy,
HTTPS and `NOTHING_HOOK_SECRET` setup, but subscribe only to GitHub pull
request events. Leave `NOTHING_TOKEN` and `NOTHING_RUN_TOKEN` unset.
Enable audit and give the hook actor `preview/web` in the dedicated
preview cluster's [operator roles](cluster.md). Use the same binding,
cutoff and revocation rules as for [push grants](#push-grants). Never
put a cluster token on the hook host.

Review the offline `nothing preview` plan above. The digest covers the
Service, Route and TTL, not the repository, branch or commit. Check those
separately and verify that the trusted image matches the full head SHA.
On a trusted administrator machine, mint a short-lived grant with
`nothing hook mint -ttl 10m "preview/web/$approval" pr-hook`. Pass its
output privately to the hook as `NOTHING_PREVIEW_TOKEN`. The grant is
reusable until expiry or revocation, but only for creating this exact
plan. It cannot close a preview. A holder can bypass the event check, so
keep it off the proxy and workers. Pin the event and plan locally, never
from webhook fields or a build script:

```sh
nothing hook preview -socket /run/preview/github.sock -state /var/lib/preview \
  -repo org/project -base main -pr 42 -head "$sha" \
  -app web -image "$image" -domain preview.example.com -ttl 2h -approve "$approval"
```

Only signed `pull_request` deliveries for `opened`, `reopened` or
`synchronize` can trigger creation. The PR must be open, not draft or
merged. The repository, base and head must all identify the same non-fork
repository. Both PR numbers, the base branch and the nonzero 40-digit
lowercase head SHA must match exactly. For `synchronize`, `after` must
also match. The signed `pull_request.updated_at` must be at most five
minutes old and at most one minute ahead. This checks a snapshot, not
live GitHub state. Stop the hook when the pin is no longer current.

The hook sends only the approved local plan inputs to `POST /v1/previews`.
It never checks out a branch or starts a Workflow. The same body limit,
HMAC, persistent replay markers and four-second API timeout apply as for
pushes. A 202 means created, not ready. A 409 means a repeated body. On
502 check the cluster before acting: the hook keeps the claim and doesn't
retry. A distinct qualifying event can create the same plan again after
expiry. Stop the hook after use and let the preview expire by TTL.

### Close a preview early

Keep `name`, `uid` (exact decimal digits) and `previewUntil` (the full UTC
timestamp) from the creation reply. When the PR closes, use those values
on the same cluster with the cluster token over HTTPS:

```sh
nothing preview close "$name/$uid" -until "$previewUntil"
```

This writes immediately. The leader removes the Route and Service and
requests stops for their running or pending instances in one Raft batch.
`closed: true` confirms the write, not that processes or streams have
stopped. A missing half, a different lifetime or a replacement under the
same name returns HTTP 409. Check the cluster rather than looking up a
new UID to retry. No command is needed if you let the preview expire.
