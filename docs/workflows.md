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

A job is a Job's spec (`run`, `retries`, `backoff`, `deadline`,
`placement`, `files`, `volumes`, ...) plus:

| Field | |
| --- | --- |
| `needs` | the jobs it starts after; a cycle is an error |
| `when` | `success` runs it when every need succeeded, `failure` when one failed, `always` once they've all ended |
| `if` | a selector over the run's values: `inputs.ref=main`, `jobs.lint.outputs.skip` (it's set), `!jobs.lint.outputs.skip` (it isn't); false skips the job, and a job that needs it then runs only with `when: always` |
| `matrix` | one Job per combination, `parallel` of them at once; the job succeeds when all do |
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

With `workspace: true` every job of a run goes on the node its first job
got, and they share a directory there, `$NOTHING_WORKSPACE` and
`${workspace}` (`/nothing/workspace` in a container). It goes when the
run's jobs do. A run whose node is lost fails: the files were there.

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

`nothing token -run release` prints a token that starts runs of `release`
and does nothing else, for a git hook or another system to hold:

```sh
curl -fsS -X POST -H "Authorization: Bearer $RUN_TOKEN" \
  "https://10.0.0.11:4650/v1/workflows/release/run?input.ref=v1.2"
```

It's made from the cluster token, as the scrape token is, so a new
cluster token changes it.

`nothing_workflow_last_success_timestamp_seconds{workflow}` is the metric
to alert on; `docs/api.md` has the rest.
