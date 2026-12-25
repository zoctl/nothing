# Pools

A `Pool` is a cloud group whose machines boot an agent with the pool's
`labels` (from the group's launch template or instance template). When a
service or job finds no node and a new machine would take it, the leader
raises the group's size, up to `max`. A node running nothing but
`every` work for `idle` is drained and its machine ended, down to `min`.
A [maintenance reservation](objects.md#rolling-maintenance) keeps the
node out of the idle count. Even after `drain` expires, the leader waits
for the reservation to clear before removing it. Shrink operations where
the cloud picks the machine wait for all reservations in that Pool.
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
