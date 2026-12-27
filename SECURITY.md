# Security

Report a hole privately: on GitHub, this repository's Security tab, then
"Report a vulnerability". Not in a public issue.

You get an answer within a week, and a fix or the reason there won't be
one before anything is made public. Only the latest release is fixed.

## What isn't a hole

- The [operator UI](docs/web.md) grants the same control as the cluster
  token. Its Unix socket has no login of its own. Protect the socket,
  require authentication on every request and keep it off the public web.
  With [draft PR submission](docs/web.md#submit-a-draft-from-the-console),
  every console user can also open drafts from any pushed branch in the
  configured repository. Protect the separate `nothing pr serve` socket
  as that same authority. Keep the GitHub token out of the UI and agents.
- [Permission checks](docs/api.md#check-permissions) over TLS let any
  bearer check its own scope on one server. The checks don't read objects
  or perform the operation. The limits below apply to the operations themselves.
- The cluster token is root. Whoever has it runs anything on every node,
  reads every Secret (`?reveal=1`) and adds and removes servers. The
  scrape token made from it reads the metrics and the targets only, and
  a workflow's run token (`nothing token -run NAME`) starts that
  workflow's runs only, with the inputs its caller picks: a workflow
  whose inputs reach a shell trusts whoever holds it that far.
  Prefer [push grants](docs/workflows.md#push-grants) for hooks. These
  expire and pin one Workflow UID and generation, but the holder can
  choose any full Git ID. Verify the commit before executing its code.
  A [preview hook grant](docs/workflows.md#github-pull-request-hook) can
  create only the approved Service, Route and lifetime. Anyone holding it
  can bypass the webhook checks and repeat creation after cleanup until
  the grant expires or is revoked. Use a separate preview cluster and
  trusted images only.
- [Service namespaces](docs/cluster.md#service-namespaces) group names for
  quotas by default. `-n` alone is not an isolation boundary. Opting into
  [isolation](docs/cluster.md#isolated-namespaces) reserves dedicated Linux
  workers, restricts source references and requires approved containers
  without host networking or host mounts. Quotas count reservations, not
  actual use. A tenant can exhaust its worker or load the shared API.
  Trust the kernel, runtime, worker operators and cluster administrators.
  Use separate clusters for hostile code or independent control planes.
- A [named observer](docs/api.md#named-observers) can read Raft status,
  metrics and scrape targets over TLS for up to an hour. `-allow` replaces
  those defaults and can grant cluster events, upgrade status and either
  the [promotion result](docs/cli.md#check-a-canary) for one Route revision
  or [launch counts](docs/cli.md#check-secret-rotation) for one Secret
  version. The counts reveal usage, not which tasks use the Secret.
  These reads can expose workload names, network addresses and Node
  versions. Events include object names (even Secrets), named approvers
  and, when recorded, Node assignments, maintenance targets, restart and
  stop categories, Raft terms and address-derived member IDs, not Secret
  values. Anyone with the token can use that name until expiry or revocation.
- A [named promoter](docs/api.md#named-promoters) can approve one Route
  step, [roll back](docs/cli.md#delegate-one-rollback) one Service or Route
  to a specific generation, [scale one Service](docs/cli.md#delegate-one-scale)
  to a reviewed count, [deploy one Service manifest](docs/cli.md#delegate-one-service-update),
  [start one Workflow](docs/workflows.md#delegate-one-start)
  with its defaults or [execute a reviewed signed stage action](docs/workflows.md#delegate-a-signed-stage-action).
  Each grant names one action and version or plan. Review the
  spec first: a rollback can change traffic, and a Service or Workflow can
  run code or use Secrets. The grant doesn't pin what a workload fetches at runtime.
  Anyone with the credential can try over TLS until the version changes,
  the token expires (at most 15 minutes) or the grant is revoked.
- A [namespace administrator](docs/cli.md#administer-one-namespace) can
  read and update member workloads. Without isolation, their code can use
  Secrets, reach other workloads and take over a host. Trust those operators
  like cluster administrators. Even with isolation, assume the administrator
  can run code inside approved images and read every key in the namespace's
  listed sources. Use a single reviewed deployment instead when the
  recipient shouldn't choose the code.
- [Operator roles](docs/cluster.md#operator-roles) are mandatory for
  namespace administrators, hook grants and service accounts, and optional
  for other named observers and promoters.
  Without `operatorRolesFile` there's no per-token revocation. With it,
  distribute revocations to every server, including
  new and recovering ones. Use a different cluster token per cluster and
  after disaster recovery so credentials can't cross clusters.
- A [Repository](docs/cli.md#repository-policy) governs checked Git writes,
  not direct administrator edits. The server trusts the caller's commit
  and manifests. Review the URL, branch, path and commit on the intended
  cluster before pinning a policy. Never put credentials in a Repository.
  Give the foreground reconciler a separate read-only Git key.
- `stageSigner` requires an independent package signature on the staging
  endpoints, not on direct administrator writes. A signer must verify the
  source and package independently. Keep its private key outside the cluster
  and never make it available to build jobs. For [publication](docs/workflows.md#publish-a-signed-package),
  pin the public key independently of the builder. Signed packages are
  still readable by anyone who can fetch them.
- An optional [backup credential](docs/cli.md#scheduled-backups) can export
  the whole Raft checkpoint over TLS. Secret values stay sealed, but KV,
  specs, outputs and other data can contain credentials in plaintext. Give
  it only to a trusted backup host. Use `backupKeysFile` for expiry and
  live revocation. The static digest has no expiry. Revoke grants on every
  server, even if the cluster token changes.
- [Scoped workers](docs/cluster.md#scoped-workers) can see their assigned
  workloads and referenced keys and can report arbitrary results for them.
  Trust the host with those workloads. Unscoped agents still have root
  access to the cluster. Protect enrollment files like credentials.
  [Network enrollment](docs/cluster.md#network-enrollment) binds a bearer
  to a placement, not to its source IP. Use a dedicated subnet and issue
  a fresh identity for every replacement.
  [Expiry and live revocation](docs/cluster.md#expiring-worker-credentials)
  apply on each server separately. They don't stop running work, erase
  local data or change the callback credential accepted by the worker.
  A [one-run worker](docs/cluster.md#one-run-workers) is trusted with the
  whole build. Its credential limits assignments, not what code can do
  on the host. Dispose of the machine after use.
  [Worker provisioning](docs/cli.md#provision-a-disposable-worker) runs a
  local hook as the operator. Trust it like the cluster administrator.
  Never take the hook, its paths or its configuration from the build.
- [Remote execution](docs/ci-distributed.md) has its own trust boundary.
  Writers can run code on workers and populate the shared cache. Workers
  see inputs and can supply false results. Use separate TLS identities,
  trusted builds only and no signing credentials on these accounts.
- Without top-level `tls`, the cluster API uses plain HTTP, with the
  token in every request ([TLS](docs/tls.md)).
- [Automatic renewal](docs/tls.md#scheduled-renewal) needs the CA key in
  `cluster-ca`. Anyone with the cluster token can sign for any name. Keep
  the CA offline if you can't grant that trust. A replacement cluster
  inherits this signer unless you [omit it during recovery](docs/cli.md#isolated-recovery).
- The ingress uses HTTP unless you set [ingress.tls](docs/network.md#https-ingress).
  Give it a separate key. TLS authenticates the server, not clients.
  Keep the listener private or put an authenticating proxy in front where needed.
  [ACME](docs/network.md#public-ingress-with-acme) publishes one configured
  name to a CA. Protect its local account and certificate keys like the
  ingress key. Check every Route reachable under that host before exposure.
