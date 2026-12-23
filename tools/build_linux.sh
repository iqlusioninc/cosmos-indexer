#!/usr/bin/env bash
# Build the indexer and proof tools without modifying the active node or wallet.
set -euo pipefail
cd "$(dirname "$0")/.."
test "$(uname -sm)" = "Linux x86_64"
export RUSTFLAGS="${RUSTFLAGS:--D warnings}"
export CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}"
revision="${GITHUB_SHA:-$(git rev-parse HEAD)}"
mkdir -p target
stage="$(mktemp -d "$PWD/target/servers.XXXXXXXX")"
trap 'rm -rf -- "$stage"' EXIT
cargo build --locked --release --bins
cargo build --locked --release --manifest-path services/jetstream/Cargo.toml
cp target/release/cosmos-{edge,origin,source,audit,tx-gateway} "$stage/"
cp services/jetstream/target/release/cosmos-stream "$stage/"
(
  cd services/adr038
  go mod verify
  go build -mod=readonly -trimpath -o "$stage/cosmos-adr038" .
)
(
  cd services/proofs
  go mod verify
  for cmd in verify update header; do
    go build -mod=readonly -trimpath -o "$stage/cosmos-$cmd" "./cmd/$cmd"
  done
)
strip --strip-debug "$stage"/cosmos-*
"$stage/cosmos-origin" check-registry config/chains.json
options=()
if [[ "${WITH_DEMO_WALLET:-0}" == 1 ]]; then
  (
    unset EDGE_URL EDGE_BACKUP_URL CDN_URL AUTH_URL CHAIN_REGISTRY WITH_PROOFS WITH_RELAY_HOST
    cd extension
    node build.mjs --out-dir "$stage/wallet"
  )
  options+=(--with-wallet)
fi
python3 tools/package_indexer.py "$stage" "$revision" "${options[@]}"
