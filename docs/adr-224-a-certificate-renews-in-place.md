# ADR-224: a certificate renews in place, and its expiry is known

**Date:** 2026-12-27 · **Status:** accepted · **Builds on:** ADR-035 (TLS on every door, §5), ADR-220 (status's setup lines),
ADR-061 (the program as a library)

## Context

A node reads a renewed certificate again without a restart only where nodes trust a private authority (`--tls-ca`). The common
case, a certificate of a public authority (certbot, cert-manager) or a company's authority in the system's store, still
takes a restart of every node, and nothing says when a certificate ends.

## Decision

1. **Without an authority, the system's authorities check a renewal.** A node reads the files again, as it does with
   `--tls-ca`. Other nodes take the renewal when no name they reach this node by is in the certificate shown (one node behind
   an address its certificate doesn't name), or when the system's authorities sign it for each such name and it is valid now.
   The system's roots are read once at start (`rustls-native-certs`, which the platform verifier already builds on, and which
   may read a file and not the network). A minimal image with no roots starts, and refuses a renewal with a name.
2. **The calls out trust every certificate shown.** Without an authority, each node's calls to another trust each certificate
   this process has shown, once each, since the nodes' files are mounted again at different seconds.
3. **A refused pair says what to do.** `pondra serve`'s log names the remedy: restart every node with the new files, or give
   them the authority (`--tls-ca`). A pair that is refused is kept as refused until a pair is shown or the files hold the
   pair shown, and the metrics say so.
4. **When it ends.** The leaf's notAfter is read from the DER when a certificate is made (UTCTime and GeneralizedTime; no
   new dependency, and bytes that aren't one say nothing). Two gauges say it: `pondra_tls_certificate_expires_seconds`
   (Unix time) and `pondra_tls_certificate_refused` (1 while the files hold a pair not shown). Neither is a process's:
   each node says its own. A node without TLS has no sample, so `pondra.metrics` gives each a null.
5. **Status says it.** `pondra status --all` reads both from each answering server's nodes, and adds one setup line per
   server: the certificate ends within 14 days, has ended, or its new files are refused. A proxy may show another
   certificate than the nodes do, and the line says what the nodes show.

## Not done

- ACME (fetching and renewing certificates ourselves): a new dependency and an HTTP-01 or DNS door of our own. Its size is to be
  measured first; certbot and cert-manager renew the files, and the node shows them.
- A timer: the files are looked at on a handshake or a call out, at most once a second, as before.
- A renewal from the same private intermediate is refused without `--tls-ca`: that is the safe answer, since the other nodes
  could not check it either.
- With an authority, the name check is by name alone now, so an expired certificate keeps its names too.

## Checks

`python3 tools/quick.py --crate platform tls` (the renewal with an authority, the renewal without one and the names a renewal
must keep, the expiry read from both time forms and from bytes cut short, the refused flag set and cleared, the calls out
trusting each certificate shown). `python3 tools/quick.py stages:: hosted:: node_metrics::` (each certificate line and its
boundary; the two gauges registered). `python3 tools/harness.py safety`: a node with no `--tls-ca` and the test authority as
`SSL_CERT_FILE` shows an authority-signed renewal with no restart, refuses a self-signed one that names it, and its two
metrics say the expiry and the refusal.
