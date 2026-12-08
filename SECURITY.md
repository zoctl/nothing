# Security

Report a hole privately: on GitHub, this repository's Security tab, then
"Report a vulnerability". Not in a public issue.

You get an answer within a week, and a fix or the reason there won't be
one before anything is made public. Only the latest release is fixed.

## What isn't a hole

- The cluster token is root. Whoever has it runs anything on every node,
  reads every Secret (`?reveal=1`) and adds and removes servers. The
  scrape token made from it reads the metrics and the targets only, and
  a workflow's run token (`nothing token -run NAME`) starts that
  workflow's runs only, with the inputs its caller picks: a workflow
  whose inputs reach a shell trusts whoever holds it that far.
- Without `tls` everything is plain HTTP, the token in every request with
  it (`docs/tls.md`).
- The ingress is HTTP. What terminates TLS for the outside goes in front
  of it.
