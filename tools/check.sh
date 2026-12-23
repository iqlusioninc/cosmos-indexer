#!/usr/bin/env bash
# Core checks are offline-capable with the locked Cargo dependencies in cache.
set -euo pipefail
cd "$(dirname "$0")/.."
export RUSTFLAGS="${RUSTFLAGS:--D warnings}"
export CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}"
cargo_flags=(--locked)
if [[ ${1:-} == --offline ]]; then
  cargo_flags+=(--offline)
elif [[ $# -ne 0 ]]; then
  echo "usage: tools/check.sh [--offline]" >&2
  exit 2
fi
python3 tools/generate.py --check
cargo fmt --check
cargo fmt --manifest-path services/jetstream/Cargo.toml --check
cargo build "${cargo_flags[@]}"
cargo clippy "${cargo_flags[@]}" --all-targets -- -D warnings
cargo test "${cargo_flags[@]}" --all-targets
python3 -m compileall -q tools
python3 -m unittest discover -s tools
test -z "$(gofmt -l services/adr038 services/proofs services/relay-sim tools/dydx_dump.go tools/http3lab)"
bash -n tools/ibc_sim.sh
bash -n tools/build_linux.sh
(cd services/adr038 && go test spool.go spool_test.go)
for file in tools/*.mjs extension/tests/*.mjs extension/examples/*.mjs; do node --check "$file"; done
node --test --test-isolation=none deploy/issuer/test.mjs tools/*.test.mjs
(cd extension && node build.mjs && node --test --test-isolation=none tests/*.test.mjs)
python3 tools/package.py
python3 tools/package_sdk.py
node tools/cost.mjs --html target/cosmos-indexer-costs.html
