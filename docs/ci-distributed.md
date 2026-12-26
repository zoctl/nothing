# Build and test on two workers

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
