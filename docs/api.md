# The API

Everything the CLI does is HTTP on port 4650 with `Authorization: Bearer
<token>`. Writes go to any server and are passed to the leader. Lists take
`?index=N&wait=30s` to block until something of that kind changes past N;
the answer's `X-Nothing-Index` is the next N.

| Endpoint | |
| --- | --- |
| `POST /v1/apply` (`?dry=1`, `?generation=N`) | YAML or JSON, all or nothing; with a generation, one object and only over that generation of it (409 otherwise, 0 for one that is not there yet) |
| `GET /v1/objects/{kind}` (`?selector=a=b`) | |
| `GET`, `DELETE /v1/objects/{kind}/{name}` | `?reveal=1` shows a secret's values |
| `POST /v1/objects/{kind}/{name}/rollback` (`?generation=N`) | |
| `POST /v1/schedules/{name}/run` | |
| `POST /v1/workflows/{name}/run` | `{"inputs":{...},"key":"K","priority":N}` or `?input.NAME=V&key=K&priority=N`: `{"run":"NAME","existing":true,"cancelled":[...]}`, `existing` when the key came to a run going, 409 when `concurrency: forbid` holds; the run token (`nothing token -run NAME`) may call this and nothing else |
| `POST /v1/runs/{name}/cancel`, `/approve?job=JOB`, `/rerun` (`?failed=1`) | |
| `POST /v1/jobs/{name}/cancel` | stops a Job's tries and keeps it |
| `GET /v1/instances/{name}/logs` (`?run=&tail=BYTES&lines=N&follow=1`) | from the node, through the server |
| `POST /v1/nodes/{name}/spec` | cordon and drain |
| `POST /v1/nodes/{name}/gc` (`?dry=1&older=24h`) | the node's gc now, through the server (`/v1/agent/gc`): `{"images":["containerd docker.io/library/nginx:latest"],"instances":[...],"workspaces":[...],"bytes":N,"errors":[...]}` |
| `GET /v1/top` | each node's CPU, memory, load and per-instance use, asked of every ready agent at once (`/v1/agent/top`); a node that doesn't answer in 3s has `error` |
| `GET /v1/status` | Raft |
| `GET /v1/metrics` | Prometheus text: `nothing_raft_*` (leader, peers, failure tolerance on the leader), `nothing_node_ready`, `nothing_instances` by owner and phase, `nothing_instance_restarts` per instance, `nothing_service_replicas`, `nothing_unplaced`, `nothing_job_phase` and `nothing_job_finished_timestamp_seconds` (by `name`, `schedule` and `phase`, and `workflow` and `run` for a run's), `nothing_run_phase` and `nothing_run_duration_seconds` (by `workflow`, `run` and `phase`), `nothing_workflow_last_success_timestamp_seconds`, `nothing_schedule_last_run_timestamp_seconds`, `nothing_pool_machines`, and with `tls` `nothing_tls_certificate_not_after_seconds`; scrape with the scrape token (`nothing token -scrape`) as a bearer token |
| `GET /v1/targets` | Prometheus HTTP service discovery: each server's `/v1/metrics` (job `nothing`, with `__scheme__` `https` when the cluster has `tls`, so the scraper needs the CA), and each ready instance of a service labelled `metrics: PORT` (plus `metricsPath: some/path` when it isn't `/metrics`), with `job` the service, `instance` the node and `role_ROLE` for its roles; `?nodes=PORT` adds every ready node as job `node` at `IP:PORT`, for node_exporter, with its labels as `label_KEY`, only those `nodeSelector=a=b,!c` matches when given |
| `POST /v1/raft/join`, `/v1/raft/remove` | `{"id":"host:port"}`, on the leader |
| `POST /v1/certificates` | `{"request":"PEM","days":N}`: a node's request signed by the CA in the Secret `cluster-ca` (`nothing cert issue`) |
| `POST /v1/kv`, `/v1/kv/keepalive` | the etcd gateway's writes, on the leader |
| `/v1/nodes/{name}/heartbeat`, `/status`, `/v1/watch` | the agents' side |
