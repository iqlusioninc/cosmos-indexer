#!/usr/bin/env bash
set -euo pipefail
cd "$RUNNER_TEMP"
base="zig-x86_64-linux-0.15.2"
if curl --proto '=https' --proto-redir '=https' -fsSL --max-time 90 \
    "https://ziglang.org/download/0.15.2/$base.tar.xz" -o zig.tar.xz; then
  echo '02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239  zig.tar.xz' | sha256sum -c -
  tar -xf zig.tar.xz
  tool="$RUNNER_TEMP/$base"
else
  # Alternative distribution of the same compiler for a mirror outage.
  echo 'ziglang==0.15.2 --hash=sha256:806316453d1ede7174ed3fefb8e5348154629089c3bb5fe812dfd0e172fac130' > zig.txt
  python3 -m pip install --target "$RUNNER_TEMP/zig-tools" --only-binary=:all: --no-deps --require-hashes -r zig.txt
  tool="$RUNNER_TEMP/zig-tools/ziglang"
fi
test "$("$tool/zig" version)" = 0.15.2
echo "$tool" >> "$GITHUB_PATH"
