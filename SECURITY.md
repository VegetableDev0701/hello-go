# Security

## Status

There are no released versions yet and no supported-version policy. The project has
not been independently audited.

## Reporting a vulnerability

Please use GitHub's private vulnerability reporting ("Report a vulnerability" under
the repository's Security tab) rather than a public issue, with steps to reproduce.

## Threat model

The design assumes:

* **Trusted nodes, untrusted clients.** Nodes in a cluster trust each other. Secure the
  peer port with mutual TLS (`-tls-ca`) and a firewall; anyone who can speak to it can
  take part in consensus.
* **Authenticated clients.** With `-tokens`, every API call needs a bearer token whose
  role allows it. Without tokens the API is open: do not expose it.
* **Hostile input.** Every decoder of bytes from the network or from disk (peer
  messages, commands, snapshots, SSTables, WAL segments, the compressor) validates
  lengths and is fuzzed. Decompression allocates at most a small multiple of its
  input, and request bodies, keys, values, transactions and watch counts are bounded.
* **Crashes, not lying disks.** Checksums detect corruption; the system assumes
  `fsync` does what it says.

Not defended against: a compromised node, a stolen token (rotate tokens by restarting
nodes with new ones), traffic analysis, or denial of service beyond the per-client
rate limit.

## Hardening checklist

1. Enable `-tls-cert`, `-tls-key` and `-tls-ca`.
2. Set `-tokens` with long random values and the least privileged role for each user.
3. Bind `-listen-raft` to a private interface and firewall it.
4. Enable `-audit-log` and ship it somewhere the nodes cannot modify.
5. Leave `-pprof-listen` off in production (it is loopback-only when on).
