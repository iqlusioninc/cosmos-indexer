"""Create a self-contained Linux AMD64 relay tool archive (requires Python 3.11+)."""
from gzip import GzipFile
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from tarfile import TarInfo, open as taropen

from storage import require

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "target" / "cosmos-indexer-self-relay-linux-amd64.tar.gz"
PREFIX = "cosmos-indexer-self-relay"
COMMANDS = ("verify", "header", "update")
FILES = [
    "LICENSE", "LICENSE-APACHE", "LICENSE-MIT", "SECURITY.md", "docs/relay.md", "docs/protocol.md", "docs/linux.md", "docs/operations.md",
    "examples/route.json",
    "extension/src/relay.ts", "services/relay-sim/relay_test.go", "tools/relay_integration.py",
    "services/relay-sim/submit_test.go", "extension/tests/relay-edge.mjs",
    "tools/package_relay.py", "tools/ibc_sim.sh", "services/relay-sim/index_test.go", "tools/sim_parity.py",
    "config/chains.json", "config/routes.json", "config/provenance.json",
    *[f"tools/{name}.py" for name in (
        "address", "events", "packet", "packet_state", "proofs", "relay", "route", "self_relay",
        "relay_host", "storage", "update_client",
    )],
]


def launcher(folder):
    require(folder in ("bin", "target/relay"), "invalid binary directory")
    return b'''#!/bin/sh
set -eu
root=$(CDPATH="" cd -- "$(dirname -- "$0")" && pwd)
export PATH="$root/''' + folder.encode("ascii") + b''':$PATH"
exec python3 -EBs "$root/tools/self_relay.py" "$@"
'''


def pack(root, path):
    with path.open("wb") as output, GzipFile(filename="", mode="wb", fileobj=output, mtime=0) as stream:
        with taropen(mode="w|", fileobj=stream) as archive:
            def add(name, data, executable=False):
                entry = TarInfo(PREFIX + "/" + name)
                entry.size = len(data)
                entry.mode = 0o755 if executable else 0o644
                archive.addfile(entry, BytesIO(data))

            add("cosmos-self-relay", launcher("target/relay"), True)
            for name in FILES:
                file = root / name
                require(file.is_file() and not file.is_symlink(), "missing or linked relay input")
                add(name, file.read_bytes())
            for command in COMMANDS:
                name = "target/relay/cosmos-" + command
                file = root / name
                require(file.is_file() and not file.is_symlink(), "missing or linked relay tool")
                raw = file.read_bytes()
                require(raw[:6] == b"\x7fELF\x02\x01" and raw[18:20] == b"\x3e\x00",
                        "build the Linux AMD64 tools before packaging")
                add(name, raw, True)
    return sha256(path.read_bytes()).hexdigest()


if __name__ == "__main__":
    checksum = pack(ROOT, OUT)
    line = checksum + "  " + OUT.name + "\n"
    OUT.with_suffix(OUT.suffix + ".sha256").write_text(line)
    print(line, end="")
