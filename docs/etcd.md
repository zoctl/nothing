# etcd for Patroni

With `etcd:` set, each server answers etcd's v3 JSON API (the one
Patroni's `etcd3` DCS uses) from a key-value space in Raft: ranges, puts,
deletes, transactions, leases, watches, the member list and user
authentication. Writes go to the leader, which also expires leases nobody
kept alive. Patroni's config:

```yaml
etcd3:
  hosts: [10.0.0.11:2379, 10.0.0.12:2379, 10.0.0.13:2379]
  username: patroni
  password: ...   # the Secret named in etcd.users
```

Only the JSON gateway is there, no gRPC, so `etcdctl` doesn't work; the
revision is the Raft index and there's no compaction call, the watch
history keeps the last 4096 changes.
