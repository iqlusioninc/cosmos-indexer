#!/usr/bin/env bash
# Run against ibc-go's own pinned module graph. Only the test binary uses this
# module. Production components have their own separate locks.
set -euo pipefail
cd "$(dirname "$0")/.."
export INDEXER_ROOT="$PWD"
export PATH="$INDEXER_ROOT/target/relay:$PATH"
test -x target/relay/cosmos-verify
export NO_PROXY=127.0.0.1,localhost
export no_proxy="$NO_PROXY"
source_module=github.com/cosmos/ibc-go/v8@v8.8.0
module=$(go mod download -json "$source_module" | python3 -c '
import json, sys
result = json.load(sys.stdin)
if "Error" in result:
    raise SystemExit(result["Error"])
print(result["Path"], result["Version"], result["Sum"], file=sys.stderr)
print(result["Dir"])
')
cd "$module"
go test -v -mod=readonly -count=1 -timeout=2m -run '^TestRelaySimApps$' \
  "$INDEXER_ROOT/services/relay-sim/relay_test.go"
