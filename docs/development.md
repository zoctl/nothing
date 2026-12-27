# Build and release

```sh
make build        # bin/nothing
make install      # into ~/.local/bin (BINDIR=... to change it)
make check        # the Go pins, gofmt, no cgo, vet, tests with -race, cross builds, examples
make package      # dist/nothing-<version>-linux-arm64.zgap (ARCH=amd64 for x86)
make release      # what a release carries, in dist/
```

The drift tests use Git 2.45 or newer (`--no-lazy-fetch`).

To check the [console](web.md) in headless Chrome or Chromium, set
`NOTHING_TEST_CHROME` to the executable. The test uses fresh profiles,
wide and narrow windows, a local page and synthetic responses. It checks
navigation, the Pool and Job examples in Create, reports, filters, the
incident timeline and draft PR submission, not the HTTPS proxy, sign-in,
GitHub or live changes.

```sh
NOTHING_TEST_CHROME=chromium go test -race ./internal/web -run '^TestBrowser$' -count=1
```

To run [the CI example](workflows.md#build-and-package) end to end,
install `everything` and `zgap` on `PATH`. The test needs `sha256sum`
and permission to start everything's OS sandbox. It uses a temporary
Git repository, a private cache and the in-memory cluster. It checks a
failed test, a passing commit behind the branch tip, reuse of cached
results and the package digest. It builds a temporary `nothing` with
`GOPROXY=off`, stores the package through the Workflow and reads it
back by digest. Run as a non-root user. It executes the generated launch
command against the retrieved package in a temporary directory and tests
both approvals with simulated HTTPS. No release node serves traffic. It
previews GitHub statuses for passing and failing commits without contacting GitHub.
`TestRemoteBuildServices` checks the TLS and placement settings and
`TestRemoteBuildWorkflow` uses a fake client with real Git to check revision
selection and failure propagation. For real action placement and cache hits,
run [ci-remote-check](ci-distributed.md) against the deployed Services.
The [two-worker fixture](ci-distributed.md#independent-jobs-without-a-server) also checks that a failing
`everything test` blocks the join even when `everything build` succeeds.

```sh
NOTHING_TEST_BUILD_TOOLS=1 go test -race ./internal/e2e -run '^TestBuildWorkflow(Distributed)?$' -count=1
```

Run the isolated machine loss rehearsal from `make check` with `-v` to
print the measurements and `-count=1` to skip the test cache:

```sh
go test -race ./cmd/nothing -run '^TestSnapshotMachineLoss$' -count=1 -v
```

Five voters lose two successive leaders. The three survivors run a
synthetic Service and take an online backup. Two survivors can't take
another. The test stops every server and agent, discards their directories
and recovers the archive onto three new voters. The old token must fail.
On both the original and replacement agents the test waits for a Ready
assignment, then sends a request through a file in the instance directory.
The Service checks its Config and Secret before replying with the node name
and the probe for that assignment. The replacement must have a new assignment.

Read the `synthetic recovery` line as follows:

- `restore_to_usable` starts after source teardown, before preparing the
  recovery seed, and ends at the verified replacement reply. It includes
  election, credential checks, signer setup and scheduling.
- `quorum_loss_to_usable` starts when the third voter is taken down. It
  also includes the failed minority backup attempt and source teardown.
- `acknowledged`, `restored` and `lost` count only synthetic Config writes
  acknowledged by the API and checked on the source. The test checks each
  value on the replacement. Both writes before the save must survive and
  both after it must be absent. No marker writes race the save.
- `ack_gap` runs from the last restored write's acknowledgement to the
  final source write's acknowledgement. `point_age_at_loss` runs from that
  same restored acknowledgement to quorum loss. These are client-observed
  intervals, not timestamps of the internal Raft snapshot.

Raft, agents and the CLI use HTTPS over in-memory connections. Each cluster
has its own CA and each voter has a certificate for its IP. A client that
trusts only the old CA must reject the replacement cluster. The test checks
certificate issuance before backup, checks that omitting the old signer
leaves issuance disabled, then installs the new signer and verifies a
worker certificate against the new CA.

The test runs real exec processes with synthetic data only. It opens no
TCP ports and uses no live cluster or external network. It doesn't measure
host provisioning, archive transfer, traffic failover, disks failing
mid-write, volumes or fencing. Timings are observations from this run,
not pass thresholds or production recovery guarantees.

Unlike this test, [snapshot drill and recover](cli.md#isolated-recovery)
never start workloads from a backup. `go test -race ./cmd/nothing -run
'^TestSnapshotReplacementDrill$'` tests the final seed on three and five
fresh Raft voters with in-memory transport. It checks replication past the
seed index, the drill budget and removal of temporary directories.

`go test -race ./internal/node ./internal/agent ./cmd/nothing -run Handoff`
checks the [supervisor handoff](cluster.md#hand-off-running-services).
The node test signals the supervisor helper during a watch, replaces the
helper with exec and checks the same child's logs, exit, restart and stop.
`TestMultiHandoff` repeats this with three instances of two Services. It
also checks that changing the last launch prevents all three adoptions.
It uses an in-memory leader and tests the agent's descriptor protocol
separately. `TestSocketHandoffExec` checks descriptor inheritance through
exec and cleanup on failure with files in place of systemd listeners. The
socket tests use fake listeners, not a live systemd unit.
`TestContainerdHandoff` uses a fake attached `ctr`, simulated
process records and cgroups. It checks refusal on identity changes,
resumed signals, cleanup and the image GC hold. `TestHandoffNamespace`
and `TestHandoffColdCgroup` check that a cold supervisor won't kill
leftovers, including a simulated task with no container. The tests don't
exercise a real daemon or shim. Test those on a disposable Linux node
before relying on a particular version of `ctr`.

`go test ./internal/agent ./cmd/nothing -run TestSupervisorSlot` checks
[supervisor slots](cluster.md#try-a-supervisor-once). A local Unix datagram
socket stands in for systemd. The timeout test kills a stuck shell and
runs the launcher again. It doesn't exercise the service manager's timer.
`go test ./internal/node ./internal/server -run 'TestSupervisorTrial|TestUpgradeWithoutQuorum'`
checks the bootstrap watch, quorum loss, a changed Node or assignment,
server failover and rejection of an older first watch after acceptance.

On Linux, `go test ./internal/agent ./internal/node -run 'Rescue|Fallback'`
checks [one-shot rescue](cluster.md#survive-one-supervisor-crash) and
[guarded handoff](cluster.md#keep-the-previous-supervisor-through-handoff).
`TestFallbackSet` transfers two pipes and rejects a missing reader, duplicate
PID or exited peer. `TestFallbackWatch` checks disarm on uncordon.
`TestRescueGuard` exercises a fatal signal and a nonzero exit. It
checks forwarding `SIGTERM`, then kills a subprocess supervisor and checks
the reparented child, pidfd, log reader and latest watch floor. `TestRescueHandoff`
uses a simulated cgroup and leader with a real shell. It checks refusal
on an assignment change, then the same PID, logs, exit 17 and one restart.
`TestRescueContainerd` repeats the crash with a fake `ctr`, changes the
client and task start times separately and checks that neither refusal
signals, removes or replaces the task. These tests don't use systemd,
real placement, a containerd daemon or a live cluster.

For exec, to use real placement and a user change instead of a simulated
cgroup, run as root **only in a disposable Linux environment** with a
writable cgroup v2 mount, `clone3`, `/bin/sh`, `mkfifo` and `nobody`:

```sh
NOTHING_TEST_HANDOFF_CGROUP=1 go test ./internal/node -run '^Test(Child|Multi)Handoff$' -count=1
```

Nightly CI repeats the Raft, supervisor, scheduler and end-to-end suites
five times with `-race -shuffle=on`. Use the seed printed by `go test` in
`-shuffle=SEED` to repeat a test order. No live cluster is involved.

go.mod's `toolchain` line is the Go that CI and a release build with,
and `everything.hcl` pins the one everything's actions fetch. A new Go
release moves both, and `make check` fails while they differ:

```sh
go get toolchain@go1.27.6
# version = "1.27.6" in everything.hcl, then:
everything lock -upgrade
```

## Release provenance

Run `make check`, create each new release tag with `git tag -s` and check
it with `git verify-tag` before pushing. Never replace a published tag.
Pushing a `v*` tag starts the release workflow. It runs
checks on Linux (including macOS cross builds and `sh install_test.sh`),
then `make release` with zgap. Before publishing, it signs GitHub build
attestations for the binaries, both zgap packages and `checksums.txt` in
`dist/`. A local `make release` doesn't sign anything.

By default `install.sh` checks the binary against the same release's
`checksums.txt`. That catches a bad download, not someone replacing both
files. To require independent evidence from GitHub Actions, review the
installer and run it with a recent `gh` signed in to github.com:

```sh
NOTHING_VERIFY_ATTESTATION=1 sh install.sh
```

This also verifies SLSA build provenance for both downloads with
`gh attestation verify`. The signer must be `zoctl/nothing`'s release
workflow on a GitHub-hosted runner at the selected tag. Set `NOTHING_VERSION`
to a known tag to avoid trusting which release is latest. Verification
requires network access and fails before installation on any error,
including older releases without attestations. It never falls back to a
source build. Leave the option unset or set it to `0` for the default.

To verify a downloaded package or other release asset directly, set `tag`
and `file` to the expected release tag and local path:

```sh
gh attestation verify "$file" --hostname github.com --repo zoctl/nothing \
  --cert-identity "https://github.com/zoctl/nothing/.github/workflows/release.yml@refs/tags/$tag" \
  --source-ref "refs/tags/$tag" --deny-self-hosted-runners
```

### Verifying the published v0.4.0 tag

`v0.4.0` was published without an embedded signature. The [detached SSH
signature](v0.4.0.tag.sig) covers the exact annotated tag, including the
commit it points to. It was signed after publication. `git verify-tag`
won't find a detached signature. With an independently trusted public key
under the principal `release` in an OpenSSH allowed signers file, run:

```sh
git cat-file tag refs/tags/v0.4.0 | ssh-keygen -Y verify -n git \
  -I release -f "$ALLOWED_SIGNERS" -s docs/v0.4.0.tag.sig
```

Signed commit `4cf1f444afc86804c6142e0d729cf9eeaf564d65` records the tag
object, source commit and SHA-256 of the published `checksums.txt`. Verify
build provenance separately as above.

## Layout

| Path | |
| --- | --- |
| `cmd/nothing` | the CLI and `nothing agent` |
| `internal/web` | operator UI, embedded assets and fixed metrics queries |
| `internal/diagnostic` | CLI and operator UI reports for pending work, placement, capacity and dependencies |
| `internal/spec` | the kinds, YAML parsing, validation, `${...}` |
| `internal/store` | the objects as Raft's state machine: versions, generations, history, watches |
| `internal/raft` | Raft: elections, replication, snapshots, the HTTP transport |
| `internal/ctrl` | the controllers: pure functions from the objects to writes |
| `internal/server` | the API, leader forwarding, the leader loop, sealed secrets, the etcd gateway, the pool actuator |
| `internal/cloud` | AWS Auto Scaling and GCP managed instance groups over REST |
| `internal/node` | the node agent: runtimes, files, fetches, probes, logs, usage |
| `internal/dns` | the cluster zone |
| `internal/ingress` | the HTTP router |
| `internal/acme` | supervisor's ACME client, TLS-ALPN challenges and certificate cache |
| `internal/agent` | the config and wiring them into one process |
| `internal/e2e` | whole clusters in one process over an in-memory network |
| `internal/testpipe` | buffered in-memory connections for agent and recovery tests |
| `deploy/` | the zgap package |
