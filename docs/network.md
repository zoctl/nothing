# DNS and the ingress

On Linux, [systemd socket activation](cluster.md#keep-dns-and-ingress-sockets-open)
can keep DNS, HTTP or HTTPS ingress and local TCP ports bound during supervisor restarts.

## DNS

Every agent answers the cluster's zone on `127.0.0.1:5354`:
`web.nothing` is the nodes with a ready instance of `web`,
`_http._tcp.web.nothing` their SRV records, `pg-0.pg.nothing` one stable
instance, `node1.node.nothing` a node. A service with `roles` (probes
like `primary: {http: /primary, port: api}`) also gets `primary.pg.nothing`:
its ready instances whose probe passes, so clients find a database's
primary without a proxy. Point the host's resolver at it for
that zone only: `Domains=~nothing` and `DNS=127.0.0.1:5354` with
systemd-resolved, or `/etc/resolver/nothing` (`nameserver 127.0.0.1`,
`port 5354`) on macOS.

Compare a role on the local agent with a recursive resolver after a switch:

```sh
nothing dns-check -resolver 10.0.0.53:53 primary.pg.nothing
```

`-authority` defaults to `127.0.0.1:5354`. Give one to eight distinct
`-resolver` addresses, different from the authority. The probe sends A and
AAAA queries over TCP directly to each endpoint with a five-second budget
per read of both families. It requires authoritative answers from the agent
and asks for recursion only on the resolvers. Exit 0 means the same nonempty
set of addresses everywhere, ignoring order, duplicates and TTL. An error,
alias, missing name or mismatch exits 1.

If you know the new primary's address, check it too. Otherwise even the
agent and all caches agreeing on the old address would pass:

```sh
nothing dns-check -expect 10.0.0.12 -resolver 10.0.0.53:53 \
  -resolver 10.0.0.54:53 primary.pg.nothing
```

Repeat `-expect` for the exact set of IPv4 and IPv6 addresses. Missing or
extra addresses fail. With `-expect` or multiple resolvers, the probe reads
the authority again at the end and fails if its answer changed. The reads
are sequential, not a snapshot. A switch and switch back between reads can
go unnoticed. Matching IPs don't prove the role has one holder.

### Single-holder roles

For a role that only one ready instance should hold, set `singleRoles`
on every agent answering these queries. Use `role.service` without the
zone. `node` is reserved for node names. Upgrade the servers and both
parts of the agent before changing the config.

```yaml
dns:
  listen: 127.0.0.1:5354
  singleRoles: [primary.pg]
```

`primary.pg.nothing` and its SRV names now return `SERVFAIL` (code 2)
unless exactly one ready, running instance wanted by the Service reports
that role and its node is ready with an IP. Two instances on one IP still
count as two. A collision with an instance name also fails. Answers have
TTL zero, including negative answers for a missing address family. Other
roles, Service names and the instance names targeted by SRV keep their
usual TTL.

This changes the supervisor's whole watch. It requests full views from
the leader after changes and polls with at most a five-second wait even
when idle. That costs more than follower reads and deltas. A configured
role fails closed 15 seconds after the start of the last successful full
leader read. Other names can still answer from the last view by default.

Set `dns: {listen: '127.0.0.1:5354', requireFresh: true}` to require this
same leader watch for the entire zone, with or without `singleRoles`.
All in-zone answers have TTL zero. Until a confirmed view arrives, after
an unconfirmed update or at the 15s deadline, even negative lookups return
`SERVFAIL`. Only `singleRoles` checks for a unique holder. This trades
availability during partitions and extra DNS and watch traffic for a
bound on stale answers. Upgrade both parts of a split agent first.

This bounds the age of the watch, not of the probe result. DNS doesn't
fence a former primary. Clients and resolvers can ignore TTLs or serve
stale answers on error. Use [`nothing doctor --dns-role`](cli.md#check-role-dns)
to check the holder against the current Service and compare DNS answers
with its node IP. Use `nothing dns-check` to see the addresses. Verify the
role at the database before writing.

## Local TCP routes

For clients on the agent's host, add `tcpRoutes` to `agent.yaml` and
restart the supervisor. This example forwards connections to the `sql`
host port of the ready `primary` of `Service/pg`:

```yaml
tcpRoutes:
  - listen: 127.0.0.1:15432
    service: pg
    port: sql
    singleRole: primary
    closeOnRoleLoss: true
    maxConnections: 64
    maxAge: 1h
```

This isn't an HTTP `Route`. No listener opens from a cluster write. Pick
up to 16 distinct `127.0.0.1` or `[::1]` addresses with ports above 1023
outside 20000-31999. Keep those ports out of static workload specs too:
the scheduler doesn't reserve local listeners. A bind error fails startup.
Scoped workers can't serve these routes.

- Omit `singleRole` to round robin new connections among ready, running
  instances still wanted by the Service. With it, exactly one such instance
  must report that role, even counting claims from unreachable nodes. A
  target needs a ready Node with a unicast IP (not loopback or link-local)
  and the named host port. Preview instances aren't targets.
- As for [single-holder DNS](#single-holder-roles), the whole supervisor
  uses full leader reads. New connections close without forwarding before
  the first view, 15s after the last confirmed read started, or without
  a target. One dial, at most 3s. The supervisor checks the endpoint again
  after dialing and never retries or replays bytes.
- `maxConnections` limits sessions per listener including pending dials
  (default 64, up to 1024). Excess connections close. `maxAge` limits
  total lifetime including dial (default 1h, 1s to 24h). Both default on
  zero. A half-close still allows a reply. A manual restart closes all
  accepted sessions. [Idle upgrades](cluster.md#upgrade-an-idle-supervisor)
  wait for sessions and dials to finish. Listeners close unless systemd
  holds them. Activated listeners queue new connections until the first
  fresh leader watch, subject to backlog and client timeouts.
- By default, sessions stay on their original backend across watch expiry,
  role changes and drain. With `singleRole`, set `closeOnRoleLoss: true`
  to cancel pending dials and close both ends of existing sessions when
  the holder changes, restarts, disappears or another instance also claims
  the role. Losing readiness, changing endpoint or going 15s without a
  fresh view also closes sessions. Upgrade both parts of a split agent
  before adding the field. Clients must reconnect. A disconnect doesn't
  tell you whether an in-flight write committed.

This passes bytes unchanged. Any local process can connect and the backend
sees the proxy's address. Require authentication and verify the backend's
identity in the application protocol, for example with end-to-end TLS.
Service names can be reused. A fresh watch doesn't guarantee a fresh probe
or fence an old primary. Verify the role before writes.

## The ingress

An agent with `ingress` serves HTTP by default on `listen` and sends a request whose
`Host` and path prefix match a `Route` to its Service's ready instances,
round robin. The longest matching path wins. For up to 5s it can retry
bodyless `GET`, `HEAD` and `OPTIONS` requests after network errors. On a
single-Service route it can also retry other requests after a failed dial
if they have no body or a known body length of at most 4 MiB.

With `backendTLS: SECRET`, ingress checks the instance's certificate for
`serverName` (by default `SERVICE.nothing`) under the Secret's `ca` and
presents its `cert` and `key` if supplied. It never falls back to HTTP.

A [PR preview](workflows.md#pull-request-previews) Route selects only
instances with its creation UID. Other Routes skip preview instances. Even
with a stale watch, an ingress that still has the Route returns 410 once
its clock reaches `previewUntil`. It checks on entry and before retries,
without cutting off requests already at a backend.

### HTTPS ingress

Set this on each ingress supervisor and restart it. Keep the listener
private until you've verified the served certificate and protocol.

```yaml
ingress:
  listen: ":8443"
  tls:
    cert: /etc/nothing/edge/cert.pem
    key: /etc/nothing/edge/key.pem
```

This serves HTTP/1.1 and HTTP/2 over TLS only, including on a systemd
socket. Don't set `h2c`. The top-level `tls` settings, including `plain`,
apply to the cluster, not ingress. `backendTLS` protects the other hop.
The zgap template writes a plaintext ingress. Keep this block in your
managed config instead of overwriting it on upgrade.

Use absolute paths to a PEM certificate chain (leaf first) and a separate
private key, outside workload directories. One certificate must cover all
the hostnames. The supervisor refuses to start without a readable,
matching pair. Publish a changed key first and replace the certificate
by atomic rename last. New handshakes use the new pair without a restart.
An unreadable or mismatched update leaves the last good pair in use.
Monitor the served names and expiry, not just the files.

For private ingress with clients that trust the cluster CA, use a
separate key and directory for [scheduled renewal](tls.md#scheduled-renewal).
After initial issuance for `web.example.com`, put a copy of the cluster's
`ca.pem` beside the ingress pair and add `renew` under `ingress.tls`:

```yaml
ingress:
  listen: ":8443"
  tls:
    cert: /etc/nothing/edge/cert.pem
    key: /etc/nothing/edge/key.pem
    renew: {names: [web.example.com]}
```

This requires cluster TLS without `plain` and a full node. It works with
or without `tls.renew` on the API certificate.

### Public ingress with ACME

A full node's supervisor can request and renew a public certificate for
one DNS name. It answers the CA's `tls-alpn-01` challenge on the HTTPS
listener. No port 80, DNS credentials, cluster signing key or separate
ACME client are needed. Ingress doesn't authenticate clients.

1. Review the CA's terms, including publication of the name in certificate
   transparency logs. Check CAA permits that CA. Point all A and AAAA
   records at this supervisor. Forward public TCP 443 to its listener,
   without terminating TLS. A systemd socket must match `listen`.
2. Create a dedicated directory owned by the supervisor, mode `0700`,
   outside workload and cluster TLS directories. Keep it across upgrades.
3. Replace `cert`, `key` and `renew` with `acme` in the managed config.
   Use a lowercase ASCII DNS name, not an IP, wildcard or list. Set
   `acceptTerms` only if you agree. For example, with Let's Encrypt:

```yaml
ingress:
  listen: ":443"
  tls:
    acme:
      host: web.example.com
      directory: https://acme-v02.api.letsencrypt.org/directory
      stateDir: /var/lib/nothing/edge
      acceptTerms: true
```

4. Restart the supervisor. Check the `ingress ACME` log and test the
   chain and name from outside with `openssl s_client -connect
   web.example.com:443 -servername web.example.com -verify_hostname
   web.example.com -verify_return_error`. Monitor expiry. The listener
   refuses normal TLS until it has a verified certificate. Both SNI and
   HTTP Host must match `host`. Check the Routes, including catchalls,
   before making the name public. Routes and requests never trigger orders.

Use a CA with same-origin HTTPS endpoints, ES256 accounts without external
account binding and TLS-ALPN validation. Redirects aren't followed. To test
with a staging CA, use its directory, a separate `stateDir` and `roots`
(an absolute path to its PEM trust anchors for **issued certificates only**).
The ACME API itself must have a system-trusted certificate. Omit `roots`
for normal system trust. Never add staging roots to production clients.

The supervisor locks `stateDir` and keeps the account key, leaf key and
chain together in `acme.json` (`0600`). Don't share, print or commit it.
Use a different directory if you change the host or CA. A valid cache works
without contacting the CA until renewal is due. In the final third of the
certificate's lifetime the supervisor orders a replacement with a fresh
key, verifies the name, key, chain and expiry, and replaces the file by
rename before switching new handshakes. A failed attempt leaves the old
pair in use until expiry. Retries wait an hour or longer if the CA asks.

For multiple ingress nodes behind one address, multiple names, or a proxy
that terminates TLS, manage the certificate at the proxy or provision the
[PEM files](#https-ingress) on each node. Challenges aren't replicated.

### Draining requests

DNS and ingress stop selecting a Service instance as soon as each agent
sees `desired: stop`, even before its readiness changes. To leave time
for existing requests, set [`stop.drain`](objects.md#a-service-or-job) on the
Service, not the Route. For a running, ready instance, the supervisor
withdraws readiness and roles and waits on the instance's node before
signalling the main run. By default it waits the full `drain` interval.

An application that tracks its own sessions can shorten that wait. For
example, with `admin` declared in the Service's `ports`:

```yaml
stop:
  drain: 30s
  drained: {http: /drained, port: admin}
```

After five seconds (one default DNS TTL), the supervisor sends an HTTP
GET directly to the node IP and the assigned host port named by `port`.
Use a clean absolute path without a query or fragment. The supervisor
uses no proxy and follows no redirects. It allows one second per request
and retries one second after each unsuccessful attempt. With `drain` of
five seconds or less it doesn't probe.

Only `204 No Content` ends the wait early. Return it only once the
application has no active sessions and will refuse new work until it
exits, including work on existing connections. A momentary count of zero
isn't enough. The GET is a status check, not a command to start draining.
If the application can't make that promise, omit `drained`.

The delay doesn't confirm that every agent has seen the change. Cached
DNS answers, retries and direct clients can still reach the instance.
Every other status (including 200), timeout or connection error leaves
`drain` as the hard limit. At that limit the supervisor signals the run
even with a probe or sessions outstanding. The usual `stop.timeout` starts
at the signal. Shutdown, deletion, replacement, loss of the assignment or
main process exit can cut the wait short. Long streams can still break.

### Route gRPC

Upgrade the servers and ingress supervisors first. Use [HTTPS](#https-ingress)
or, for a private cleartext listener, set `ingress: {listen: ":8080", h2c: true}`
and restart the supervisor. Only `h2c` adds cleartext HTTP/2 alongside
HTTP/1 for all Routes. Cleartext clients must speak HTTP/2 from the first byte,
not use an HTTP/1 Upgrade request. A proxy terminating TLS needs to speak
HTTP/2 to ingress.

```yaml
kind: Route
name: echo
spec:
  host: rpc.example.com
  path: /example.Echo
  service: echo
  port: rpc
  grpc: true
```

A call to `/example.Echo/Chat` goes to a ready `echo` instance on its
`rpc` port. The path and authority stay intact. `grpc: true` accepts
HTTP/2 POST with `application/grpc` or a codec suffix such as `+proto`,
not gRPC-Web. The backend must speak cleartext HTTP/2 unless you set
`backendTLS`. With TLS, it must negotiate `h2`. There is no HTTP/1
fallback.

Ingress picks a backend once per RPC and opens a dedicated connection.
It streams both ways, forwards response trailers and never retries the
call, even on a failed dial. A canary split counts calls, not messages.
`backendTimeout` runs until response headers. The circuit breaker sees
HTTP status, not `grpc-status` in trailers. Ingress errors use ordinary
HTTP status codes. Set client deadlines and check the final RPC status.

### Limit requests on a Route

Upgrade the servers and restart every ingress supervisor before relying
on `limits`. Older supervisors can ignore them. A control-only upgrade
leaves the old supervisor running.

```yaml
kind: Route
name: web
spec:
  host: web.example.com
  service: web
  limits:
    requestsPerSecond: 100
    burst: 20
    maxInFlight: 40
    backendTimeout: 3s
```

Each ingress enforces its own limits across all clients and both sides
of a split. Two ingresses can therefore admit twice as many requests.
Omit `limits` for the usual behavior, or set any of these controls:

- `requestsPerSecond` refills a bucket continuously. It starts full and
  holds at most `burst` requests (default 1). `burst` needs a rate.
- `maxInFlight` counts requests from admission until the handler returns,
  including uploads and streaming responses. The integer limits take
  positive values up to 2147483647. Zero is the same as omission.
- `backendTimeout` is a positive duration. The clock starts after any
  small request body has been buffered and runs through dialing, sending,
  retries and backoff until the final response headers. Expiry cancels
  the backend request and returns 504. It doesn't extend existing dial,
  header or retry limits, set a client read deadline, cap the response
  stream or guarantee a write didn't reach the Service.

A full concurrency limit or empty bucket returns 429 with `Retry-After: 1`
before selecting a Service. Retries cost no extra tokens. Accepted
requests count even when the Service is down. Watch refreshes and canary
steps keep the bucket and active count. Restarting ingress, replacing the
Route or removing both admission limits discards that state.

### Skip failing backends

To enable a passive circuit breaker, set all three fields under the
Route's `spec`:

```yaml
limits:
  backendTimeout: 3s
  failureThreshold: 3
  openFor: 15s
```

Here each ingress skips a backend for 15s after three consecutive failed
attempts. It counts a dial failure or a 5xx response, plus network errors
and backend timeouts on bodyless GET, HEAD and OPTIONS. A response below
500 clears the count, including a 4xx. Client cancellations, other
transport errors and failures after response headers don't count either
way. A 5xx goes back to the client without a retry.

After `openFor`, one real request can try that backend. A failure starts
another full wait. A success restores normal traffic. If the result was
inconclusive, another request can try. Ingress never switches Services
because of an open circuit. If all ready backends of the selected Service
are blocked, it returns 503. This includes a canary with ready instances
but no available circuit.

State is local to the ingress, Route revision, Service and ready instance
at its IP and port. A watch refresh keeps it. Restarting ingress, editing
the Route spec or losing readiness clears it. This doesn't change cluster
readiness, DNS or canary promotion. The breaker alone sends no probes.

### Check backends from ingress

Upgrade servers and ingress supervisors before using `health`. Old
supervisors can ignore it. On an HTTP Route (not `grpc`), set all three
fields under `spec`:

```yaml
health: {path: /ready, every: 5s, timeout: 1s}
```

Each ingress sends a GET straight to each ready backend on the Route's
port, including the canary at zero weight. Use a cheap, read-only path
on both Services. The check uses a new connection, the Route's Host and
its usual backend TLS settings, without client headers or cookies. Only
2xx headers before the deadline count. It doesn't follow redirects or
inspect the body.

- `path` starts with `/` and takes up to 1024 ASCII letters, digits and
  `/_-.~`. No repeated or trailing slash (except `/`) or `.` or `..`
  segments. The Route's path prefix isn't added.
- `every` is 1s to 5m between starts. `timeout` is 100ms to 30s and no
  longer than `every`. Checks don't overlap for one backend on one Route.
  Each ingress runs up to 32 checks at once, outside request limits.
- The first check starts without waiting for client traffic. A backend
  needs a pass before use and after any failure. A pass expires `every`
  plus `timeout` after the check started, even if other checks are queued.
  A changed Route spec, ready instance, address or TLS configuration needs
  a new pass. Without a local routing table refresh for 90s, checks and
  traffic on these Routes stop until a refresh and a pass. A refresh
  doesn't prove the server still leads.
- Ingress skips failures within the chosen Service. If none of its ready
  backends pass, that share gets 503. Active checks neither reset nor trip
  the passive breaker. Probe results alone don't change DNS, cluster
  readiness or staged promotion. With `canaryMetrics`, a real canary
  request that gets this 503 counts as an error.

### Split traffic between two Services

Upgrade and restart each ingress supervisor before using split routes.
A normal split-mode deploy restarts control only. An old supervisor can
continue sending all traffic to the primary.

To try a new version on 10% of requests, run it as a separate Service and
set both canary fields on the Route:

```yaml
kind: Route
name: web
spec:
  host: web.example.com
  service: web
  canaryService: web-next
  canaryPercent: 10
  port: http
```

`canaryService` must differ from `service`. `canaryPercent` is a whole
number from 1 to 99. Each ingress counts requests per Route, not clients
or instances. Here it sends every tenth request to `web-next` and the
rest to `web`, rotating through each Service's ready instances separately.
If the canary has no ready backend, `web` gets all requests. If `web` has
none, its share gets 503 rather than promoting the canary.

`nothing get routes`, the terminal UI and the web UI show the configured
split as `web + 10% web-next`. In the terminal UI, press Enter on the Route
for instances of both Services. In the web UI, the Route links to both
Services and each lists the Route. An unfiltered `nothing get` and both
UIs flag a missing canary Service.

Both Services must be trusted with the same requests, including cookies
and authorization headers. A split Route requires a named `port` shared by
both Services, regardless of port order. Both use the same `backendTLS`.
The default TLS name follows the selected Service; an explicit
`serverName` applies to both. Ingress picks one Service per request. It
never retries writes on a split Route or retries across Services.

Remove both canary fields to roll back. To promote, also change `service`
to `web-next`.

### Stage a canary

Upgrade every server, ingress supervisor, CLI and web console before using
new steps. Older servers and ingresses may not recognize the `verifying`
or `timed` phase. Deploy both Services before applying the Route. Each needs a positive
fixed replica count (not `every`), a `ready` probe and the named port.
Use `canarySteps` instead of `canaryPercent`:

```yaml
kind: Route
name: web
spec:
  host: web.example.com
  service: web
  canaryService: web-next
  port: http
  canarySteps:
    - {weight: 5, observe: 2m}
    - {weight: 25, observe: 5m}
    - {weight: 100}
```

Weights increase from 1 through 100 and must end at 100. Each earlier
step needs at least `1s` of observation. A single `{weight: 100}` switches
all at once when ready. No CLI session needs to stay connected.

Set `manual: true` on a step to require approval **before** entering it.
For example, change the last line to `- {weight: 100, manual: true}` to
hold at 25% after the five minutes until an operator approves 100%. A
single manual 100% step gives a blue-green switch from 0%. Manual plans
show `gated` unless the plan checks HTTP traffic. Only a nonzero
`status.awaiting` offers a [promotion](cli.md#promote-a-route). Health
checks and automatic rollback continue while waiting. A leader change
invalidates an outstanding offer, not a committed promotion.

- A new Route spec pins both Service UIDs and generations. The leader
  waits at 0% until all wanted replicas on both sides are current, running
  and ready through `minReady`, on ready nodes with fresh heartbeats, IPs
  and no drain. It commits each step to Raft before starting its timer.
  A new leader keeps the weight and restarts the observation window after
  fresh heartbeats. A missing or unhealthy primary holds the weight and
  resets the timer. A different primary revision can't resume that plan.
- After traffic starts, losing canary readiness, replacing a canary backend
  or changing the canary Service spec sends traffic back to the primary,
  even after 100%. A change of canary revision also cancels a waiting plan.
  Each ingress checks the ready canary set against the leader's before
  using it. Watches can lag. A disconnected ingress may serve its last
  view. Without quorum the controller can't commit a change.
- `nothing get routes` shows the committed weight and phase, not actual
  request counts. Inspect `status` for the pins, reason and observation
  start. By default a step can pass without a request. Add `canaryMetrics`
  below to check real HTTP traffic before increasing the weight or after
  switching to 100%. Use [`nothing doctor --canaries`](cli.md#doctor) to
  find inactive plans, rollbacks, changed Service revisions and expired
  deadlines across Routes.
- To finish, wait for `promoted` (or use [a pinned CI check](cli.md#check-a-canary)),
  change `service` to `web-next` and remove
  `canaryService`, `canarySteps` and `canaryMetrics`. To abort, remove those
  fields but keep `service: web`. Traffic rollback never undoes a Service
  or migration.
  Reapplying the same spec or editing labels doesn't restart a failed plan.
  Restoring a staged spec from Route history or `snapshot recover` leaves it
  inactive at 0%. To retry, apply a primary-only Route, then the staged one.

For an approved build, [`nothing stage`](workflows.md#stage-a-build) generates
these fields and requires a manual step to 100% with a final HTTP check.

### Check HTTP traffic before promotion

Add these fields to the staged Route's `spec` above:

```yaml
  limits: {backendTimeout: 2s}
  canaryMetrics:
    ingress: [edge1, edge2]
    minRequests: 200
    maxErrorPercent: 1
    maxP99: 500ms
```

List 1 to 16 distinct, trusted ingress node names, not scoped workers.
Use TLS. The leader trusts agent heartbeats, not an independent observer.
Other ingresses still route the split but their traffic doesn't count.
Use HTTP (not gRPC) with at least one `observe`. `maxP99` must be positive
and no longer than `limits.backendTimeout`, which must fit in each `observe`.

By default HTTP checks stop when traffic reaches 100% and the phase changes
from `measuring` to `promoted`. To keep checking after cutover, add `observe`
to the 100% step. For example, for a manual blue-green switch with no
intermediate weights, replace `canarySteps` with:

```yaml
  canarySteps:
    - {weight: 100, manual: true, observe: 5m}
```

This plan shows `verifying` from the start. Approval sends all traffic to
`web-next` and starts a new check, not a second approval. Wait for `promoted`
before retiring the primary. Until then the leader can roll back on HTTP
errors or latency. Without a deadline, too few requests or missing reports
can leave the Route at 100% indefinitely.
The final `observe` requires `canaryMetrics` and must
be at least `1s`. Omit it to skip this check. For a single step without
`observe`, also omit `canaryMetrics`.

To bound the whole plan, set `progressDeadline: 30m` under `canaryMetrics`.
It requires `observe` at 100% and must exceed the sum of all `observe`
durations. Allow time for readiness, ingress reports, traffic and manual
approval. The phase is `timed` instead of `verifying`. The leader records
one UTC `status.deadline` when it arms the plan. Label edits, step changes,
report gaps and elections don't extend it. Keep server clocks in sync.

At expiry the leader rejects new approvals and rolls an unfinished plan
back to 0%, even during the final check. If a healthy canary has traffic
but the pinned primary isn't ready with fresh heartbeats, the leader holds
the weight until the primary recovers. A changed primary revision needs
operator intervention. This isn't an ingress timer: rollback needs a
leader, quorum and a watch update. A decision already appended to Raft
can commit later. The deadline no longer applies after promotion.

- Before the first step, all listed ingresses must report the same ready
  primary and canary sets the leader sees at 0%. This checks their routing
  tables, not whether clients can reach them.
- At each weight with `observe`, the leader takes a new baseline once all
  reporters see the step. Only changes since that baseline count. It waits
  for a full `observe` on the leader and each ingress, and at least
  `minRequests` canary requests in total (a positive integer). Quiet traffic
  holds the weight, even if the few requests so far failed.
- Each selected canary request counts once across retries, through final
  response headers, not the response body. A 5xx, backend timeout or
  proxy failure counts as an error. A 4xx from the backend doesn't.
  Requests rejected by Route limits, failed client body buffering and
  client cancellations before an answer don't count. Latency starts after
  buffering and includes retries.
- With enough samples, more than `maxErrorPercent` errors (whole percent,
  0 to 99, default 0) or more than 1% slower than `maxP99` (nearest-rank
  p99) rolls the Route back to 0%. The leader keeps checking the same
  cumulative window while awaiting approval. After `promoted`, only the
  readiness and revision checks remain.
- Reports travel on heartbeats. A missing report, a gap longer than the
  heartbeat TTL, a reporter restart or Node version change restarts
  sampling. A drained reporter holds the step. A leader change discards
  all samples. More than 128 simultaneous measurement windows on one
  ingress stops its reporting until the number drops. Check `status.reason`
  for a hold or rollback. `status.since` starts the window, not the sample
  count. Requests in flight or not yet reported can miss a decision.
