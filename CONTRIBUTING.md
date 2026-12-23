# Contributing

Start with the [local demo](README.md#try-the-wallet) and [core checks](tools/check.sh). A clean checkout needs stable Rust with the 2024 edition, rustfmt, Clippy, a C compiler, Linux LMDB, protoc, Python 3.11+, Go, OpenSSL 3, Node 26 and Zig 0.15.2. Networked integration runs additionally need the tools in [CI](.github/workflows/check.yml).

* Reproduce a defect with a small synthetic test. Include replays, restarts, failed requests and out-of-order delivery where relevant. Report what was run and which external services were unavailable.
* For protocol changes edit `edge.proto` and run `python3 tools/generate.py`. Commit the two generated bindings. Preserve existing tags and big-endian keys. Run the shared Rust and browser vectors.
* For a new chain, choose an unused numeric ID outside the reserved set. Include registry provenance and exact binary versions. Keep the profile disabled until the operator verifies seed coverage, storage layout, network identity, gRPC parity and recovery. Capture sanitized fixtures for upgraded modules. Keep derived channel maps consistent with `config/routes.json`.
* Include the release mode, dataset, hardware, network path and tail distributions with performance changes. Do not compare a cached lookup to a cold HTTP request.
* Keep credentials, real wallet information, paid infrastructure and live transaction submissions out of tests. Read [SECURITY.md](SECURITY.md) before reporting an issue involving sensitive data.

By submitting a contribution for inclusion in Cosmos Indexer, you agree to license it under both [Apache-2.0](LICENSE-APACHE) and [MIT](LICENSE-MIT) so recipients can choose either license.
