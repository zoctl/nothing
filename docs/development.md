# Build and release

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
