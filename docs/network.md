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

## The ingress

An agent with `ingress` serves HTTP on `listen` and sends a request whose
`Host` and path prefix match a `Route` to the route's service's ready
instances, round robin, trying the next for 5s when a dial fails
(requests without a body). A route with `backendTLS: SECRET` dials in TLS,
checking the instance's certificate for `serverName` (`SERVICE.nothing`)
under the secret's `ca`, and showing its `cert` and `key`.
