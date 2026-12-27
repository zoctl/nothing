# TLS

Without top-level `tls` the cluster API uses plain HTTP, the token in every request with
it: fine on a network nobody else is on, and not otherwise. With it, each
node has the cluster CA's certificate and its own certificate and key,
which `nothing cert` makes. The CA's key is in no file: `ca` prints it,
for wherever secrets are kept, and `sign` takes it from `NOTHING_CA_KEY`.
A node's key is made on the node and stays there.

```sh
# once: the certificate in ca.pem, the key straight into a vault
nothing cert ca -cert ca.pem | vault kv put secret/nothing ca-key=-
# on each node, with every name and address it's reached by:
nothing cert request -key /etc/nothing/tls/key.pem node1 10.0.0.11 localhost 127.0.0.1 > node1.csr
# where the CA's key can be read:
NOTHING_CA_KEY="$(vault kv get -field=ca-key secret/nothing)" nothing cert sign -ca ca.pem node1 10.0.0.11 localhost 127.0.0.1 < node1.csr > cert.pem
```

For a [scoped worker](cluster.md#scoped-workers), supply the expected names
and addresses to `cert sign` from the operator's inventory, not from the
worker. Use the same order as `cert request`. The signer checks the common
name, the DNS list and the IP list, so a request can't add the address of a
server. Without arguments after the flags, `sign` trusts the request to
choose its own names. Use that only for trusted requests.

```yaml
tls: {ca: /etc/nothing/tls/ca.pem, cert: /etc/nothing/tls/cert.pem, key: /etc/nothing/tls/key.pem}
```

The zgap package writes that block from `--set TLS='{"ca":...}'`, the
three files being on the node already.

`nothing cert check -ca ca.pem -cert cert.pem -days 60 node1 10.0.0.11`
fails when a certificate lacks a name or ends within the days, each
server's `/v1/metrics` says when its certificate ends
(`nothing_tls_certificate_not_after_seconds`), and a renewed certificate
is served without a restart. Go's TLS defaults are
left as they are (TLS 1.3 with the X25519MLKEM768 key exchange between
agents). Off a node the commands take `NOTHING_ADDR=https://...` and
`NOTHING_CACERT=ca.pem`; on one they read the config. Configure
[HTTPS ingress](network.md#https-ingress) separately.

`cert issue` is for machines trusted with the full cluster token, not
scoped workers. Only if that trust is appropriate, put the CA in the
Secret `cluster-ca` (`cert` and `key`). The machine can then ask for its
certificate with the CA's certificate and the cluster token:

```sh
NOTHING_CONFIG=/etc/nothing/agent.yaml nothing cert issue \
  -key /etc/nothing/tls/key.pem -cert /etc/nothing/tls/cert.pem "$(hostname)" "$address"
```

Any server signs, for 825 days at most. Whoever has the cluster token can
also read every Secret. Without `cluster-ca` the cluster signs nothing.
Changing the token or installing new TLS files doesn't replace that Secret.
Use `-omit-cluster-ca` in `snapshot drill -replacement` and `snapshot recover`
to [leave the old signer behind](cli.md#isolated-recovery).

## Scheduled renewal

On a node already trusted with the full cluster token, the agent can
renew existing certificates through the cluster signer. Requires TLS
without `plain`. Upgrade both parts before adding `renew` to the config:
old agents reject unknown fields. Omit it to leave renewal off.

```yaml
tls:
  ca: /etc/nothing/tls/ca.pem
  cert: /etc/nothing/tls/cert.pem
  key: /etc/nothing/tls/key.pem
  renew:
    names: [node1, 10.0.0.11, localhost, 127.0.0.1]
    before: 30
    days: 90
```

Use the names and addresses from inventory in the original request order.
`before` and `days` are whole days, defaulting to 30 and 90 respectively
when omitted or zero. Set `1 <= before < days <= 825`. You can also renew
[private ingress](network.md#https-ingress) independently.

Restart the agent after changing the config. On a split node, control
runs both checks, not the supervisor. It checks at startup and every 12
hours, or after one hour if either check fails. It logs each result and
continues serving on failure. Monitor the served expiry as well as the
logs. It uses `servers`, the agent token and the CA loaded at startup,
not CLI environment overrides.

Alternatively, run the same check from a daily timer as the agent user
with the usual CLI addresses, CA and token:

```sh
nothing cert renew -dir /etc/nothing/tls -before 30 -days 90 \
  node1 10.0.0.11 localhost 127.0.0.1
```

Both methods use the same safeguards:

- Give each certificate a private local directory (`0700`) with the
  original `ca.pem`, `key.pem` (`0600`) and `cert.pem` from `nothing cert`,
  one PEM per file. Use absolute paths in the agent config. No symlinks,
  group or other writes, or paths writable by workloads. Renewal locks the
  directory. Use one scheduler and disable it for manual changes.
- The current certificate must still be valid under that CA for that key
  and exactly those names. Outside the renewal window the check reports
  `not due` with the expiry and doesn't contact the cluster.
- When due it sends a fresh request with the existing key's public part
  to `/v1/certificates` over HTTPS, without redirects. The configured CA
  must match the directory's `ca.pem`.
- The new certificate must pass the same checks, extend past the renewal
  window and not outlive the CA. Renewal rechecks the files, replaces only
  `cert.pem` by rename (`0600`) and reports `renewed` with the expiry.
  New handshakes pick it up without restarting the agent.

Don't give a scoped worker the cluster token for this. If you keep the CA
key offline, keep using `request` and `sign`. If the old certificate
expires, issue a new one manually. Renewal doesn't rotate the node key,
renew the CA or contact a public issuer. For public ingress, use the
supervisor's separate [ACME client](network.md#public-ingress-with-acme).

## Switch a running cluster

A running cluster switches without stopping: give every node its
certificate and `tls` with `plain: true`, one at a time. Such a node
answers TLS and plain HTTP on the same ports, and falls back to plain
for a server that doesn't answer a TLS handshake (never for one whose
certificate is wrong). Once all have it, take `plain` out, again one at
a time. Until then someone in the path can still make two nodes talk in
the clear. Servers with `plain: true` refuse [named promoter](api.md#named-promoters)
and [namespace administrator](api.md#namespace-administrators) credentials
so they can't forward them over a cleartext connection.
