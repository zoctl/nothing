# Pools

A `Pool` is a cloud group whose machines boot an agent with the pool's
`labels` (from the group's launch template or instance template). When a
service or job finds no node and a new machine would take it, the leader
raises the group's size, up to `max` and any [growth limits](#growth-limits).
A node running nothing but
`every` work for `idle` is drained and its machine ended, down to `min`.
Keep [recovery nodes](objects.md#recovery-nodes) out of the group's labels.
The controller won't select one as idle, and a matching reserve can block
a provider-selected removal for the whole Pool.
A [maintenance reservation](objects.md#rolling-maintenance) keeps the
node out of the idle count. Even after `drain` expires, the leader waits
for the reservation to clear before removing it. Shrink operations where
the cloud picks the machine wait for all reservations in that Pool.

## Shared demand

When several Pools can take the same work, the leader counts each pending
Service replica or Job once per pass. It tries machines still within `boot`
and those needed to reach `min` before requesting extra machines anywhere.
Then it sizes growth for the remaining work within each Pool's limits.
Both passes visit Pools by name, not by price. A machine that hasn't joined
by the boot timeout no longer covers demand. Another Pool can then grow.

For example, if three replicas need a machine each and the first Pool can
add only one, the second can request two. When the first Pool's cooldown
ends, it won't request another machine for those replicas while the other
two are still booting.

Each Pool packs pending Service copies in [priority class order](objects.md#placement),
then by name, before Jobs. Changing the order can change how many machines
it requests. This estimates capacity, not placement. A joining node can
receive other work, and a late boot can leave excess capacity until idle
removal. Upgrade all servers before relying on shared demand.

For [topology spread](objects.md#placement), each Pool can claim only as
many copies as fit under every `maxSkew`. Pools sharing a rack share its
allowance, even if several copies fit on one machine. Starting machines
don't raise the minimum domain count until replicas are placed. Rules on
`name` don't trigger growth: the Pool can't predict a new node's name.

Set `spec.node.disk` (MiB) and `spec.node.iops` (operations per second)
to match the agent's [storage offers](objects.md#resources). The Pool packs
requests against both totals. An omitted offer counts as zero.
After an election, the leader waits for matching nodes to report or time out
before treating a storage request as unmet.

Work with [pressure requirements](objects.md#node-pressure) doesn't trigger
Pool growth: a hypothetical machine can't report a clear reading. Keep a
minimum or provision nodes separately if that work needs room.

## Provider credentials and example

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

## Growth limits

Upgrade all servers first. Older leaders can ignore or drop the limits.
These optional fields go under `spec` on an AWS or GCP Pool:

```yaml
min: 1
max: 8
cooldown: 2m
maxGrowth: 2
hourlyBudget: {machineMilliUSD: 35, limitMilliUSD: 150}
```

Here the controller can ask for two more machines every two minutes,
up to four at $0.035 each ($0.140/hour). `maxGrowth` caps each increase
in desired size for waiting work. Zero or omitted means no step limit.
The cloud request also grows by at most that step, except to restore
`min`. If the cloud falls behind the plan, it can catch up in successive
requests without another cooldown.

`hourlyBudget` uses your estimate, not live prices. Both rates are positive
integers in thousandths of a US dollar per hour, up to 2147483647. Divide
`limitMilliUSD` by `machineMilliUSD` and round down. That many machines
must cover `min`; `max` still applies. A lower budget blocks further growth
above the new limit, including retries of an older plan. It doesn't force
machines out. Idle removal, failed boots and lowering `max` can still shrink
the group. `nothing get pools` shows the reason when growth is limited.
Use [`nothing autoscale --pool-cost`](cli.md#preview-pool-costs) to compare
estimated hourly costs with and without a proposed Service increase.

The leader checks the plan and confirms quorum before requesting growth.
A change can't cancel a cloud request already in flight. This isn't a cap
on the bill: prices, external changes to the group, replacement machines,
storage and network charges can all change actual spending. Keep provider
limits and billing alerts. The [metrics](api.md) compare the desired count
at the configured price with the hourly budget, not actual spending.
