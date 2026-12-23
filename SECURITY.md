# Security

This project is experimental. Use synthetic accounts and test networks for development. Keep production use gated on independent review, real-chain parity, proof interoperability and failover tests.

## Reporting a concern

If enabled, use [GitHub private vulnerability reporting](https://github.com/iqlusioninc/cosmos-indexer/security/advisories/new). Otherwise contact the repository maintainers privately before disclosing details. Include a minimal reproduction on synthetic data, component version, expected behavior and impact. Never attach keys, tokens, production address samples, request captures or database snapshots to an issue.

## Trust boundaries

* Direct submission requires an explicitly enrolled validator, a private tunnel and dedicated TLS identities. Protect the gateway's client CA as a submission authorization boundary. Give the process no signing keys or node-home access. A recipient can forward or disclose signed bytes even in proposer-only mode. Verify block execution independently before relying on a CheckTx response.

* Only the signer controls keys. No service needs a mnemonic. The popup is watch-only. Its simulation request replaces the signature with zeros. Anyone who receives the original signed transaction may broadcast it. Never submit a live signature to a simulation endpoint.
* Portfolio state is an indexer assertion. Verify important transactions and specific balances using independent nodes and trusted headers. On-chain validation remains authoritative.
* [Account keys and permissions](docs/authority.md) rely on trusted indexed state. Rotation can leave grants and withdrawal addresses intact. ADR-036 verifies an off-chain message against one key. It cannot establish when, where or why the signature was made. Keep local receipts optional and avoid logging signatures or messages.
* Operators control node binaries, decoder versions, RPCs, NATS permissions, signing keys for checkpoints, archive and session issuer. A compromised origin can falsify the portfolio. Checkpoint signatures authenticate a publisher, without proving state against a chain.
* Never log address keys, POST bodies, bearer tokens, proof contents, raw event data or transaction payloads. Disable proxy request sampling and redact traces. Keep the raw spool, parity samples, snapshots, backups, Terraform state and private inventory isolated. See [privacy](docs/protocol.md#privacy).
* Expose only the reviewed proxy routes. Protect brokers on a private network, separate writer and reader credentials, restrict public bucket writers and use short-lived scoped sessions. A Turnstile challenge and a callback bound to the extension ID are abuse controls. They cannot prove an unmodified browser or extension.
* Treat third-party metadata, token names, gateway responses, packet memos and proof files as untrusted. Do not sign based on a label, a verified proof of a different height or an indexer status badge.
* A build with `WITH_RELAY_HOST=1` can contact a local Chrome messaging host. Install only reviewed copies of the host and verifier in a private directory. Pin one trusted extension ID. The helper cannot sign or broadcast and accepts no endpoint or executable from the popup. Treat its node responses and unsigned files as sensitive. Check every field in a trusted signer.

If an origin, broker or snapshot key is suspect, stop serving the affected epoch. Preserve the private evidence, rotate credentials, independently re-establish the trusted seed and rebuild under a fresh stream identity and cache namespace. Reconcile balances before reopening reads or submissions.
