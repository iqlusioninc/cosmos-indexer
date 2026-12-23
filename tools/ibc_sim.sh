#!/usr/bin/env bash
# Run against ibc-go's own pinned module graph. Only the test binary uses this
# module. Production components have their own separate locks.
set -euo pipefail
cd "$(dirname "$0")/.."
export INDEXER_ROOT="$PWD"
export PATH="$INDEXER_ROOT/target/relay:$PATH"
test -x target/relay/cosmos-verify
test -x target/debug/cosmos-origin
test -x target/debug/cosmos-edge
test -x target/debug/cosmos-audit
(cd services/adr038 && go build -trimpath -mod=readonly -o ../../target/relay/cosmos-adr038 .)
export NO_PROXY="${NO_PROXY:+$NO_PROXY,}127.0.0.1,localhost"
export no_proxy="$NO_PROXY"
source_module=github.com/cosmos/ibc-go/v8@v8.8.0
for attempt in 1 2 3; do
  if result=$(go mod download -json "$source_module"); then
    break
  fi
  printf '%s\n' "$result" >&2
  if ((attempt == 3)); then exit 1; fi
  sleep "$((attempt * 2))"
done
module=$(printf '%s' "$result" | python3 -c '
import json, sys
result = json.load(sys.stdin)
if "Error" in result:
    raise SystemExit(result["Error"])
if result["Sum"] != "h1:Xn4/Xzt7JZihKRRSe8xJ65zG7PwrSnIWYRoQDK9hhME=":
    raise SystemExit("unexpected ibc-go module checksum")
print(result["Path"], result["Version"], result["Sum"], file=sys.stderr)
print(result["Dir"])
')
cd "$module"
go test -v -mod=readonly -count=1 -timeout=5m -run '^Test(RelaySimApps|BankParity)$' \
  "$INDEXER_ROOT"/services/relay-sim/*_test.go
