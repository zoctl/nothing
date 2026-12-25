# DNS and the ingress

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

`-authority` defaults to `127.0.0.1:5354`. Give two different IP:port
addresses. The probe sends A and AAAA queries over TCP directly to each,
with a five-second budget per endpoint. It requires authoritative answers
from the agent and asks for recursion only on the resolver. Exit 0 means
the same nonempty set of addresses, ignoring order, duplicates and TTL.
An error, alias, missing name or mismatch exits 1. The reads are sequential:
a switch between reads can look like a stale cache. Agreement doesn't prove
the agent has seen the latest role change or that the role has one holder.

## The ingress

An agent with `ingress` serves HTTP on `listen` and sends a request whose
`Host` and path prefix match a `Route` to its Service's ready instances,
round robin. The longest matching path wins. For up to 5s it can retry
bodyless `GET`, `HEAD` and `OPTIONS` requests after network errors. On a
single-Service route it can also retry other requests after a failed dial
if they have no body or a known body length of at most 4 MiB.

With `backendTLS: SECRET`, ingress checks the instance's certificate for
`serverName` (by default `SERVICE.nothing`) under the Secret's `ca` and
presents its `cert` and `key` if supplied. It never falls back to HTTP.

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
