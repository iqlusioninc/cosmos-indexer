"""Package an explicit list of operator files and Linux x86-64 executables."""
import argparse
from gzip import GzipFile
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import re
from tarfile import TarInfo, open as taropen
import tempfile
import tomllib

from storage import canonical, require
from package import wallet_files
from package_relay import launcher

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT/"target"/"cosmos-indexer-linux-amd64.tar.gz"
PREFIX = "cosmos-indexer"
BINS = ["cosmos-"+b for b in ("edge","origin","source","audit","stream","adr038","verify","header","update","tx-gateway")]
FILES = [
    "LICENSE","LICENSE-APACHE","LICENSE-MIT","SECURITY.md","edge.proto","Cargo.toml","Cargo.lock","services/jetstream/Cargo.lock",
    "services/adr038/go.mod","services/adr038/go.sum","services/proofs/go.mod","services/proofs/go.sum",
    "docs/linux.md","docs/operations.md","docs/protocol.md","docs/relay.md","docs/benchmarks.md","docs/sdk.md","docs/routing.md",
    "deploy/routing/cosmos-tx-gateway.service","deploy/routing/gateway.json.example","deploy/routing/routes.json.example",
    "examples/registry.json","examples/blocks.jsonl","examples/route.json","examples/public-sample.json",
    "examples/holder-sample.json","examples/authority.jsonl","docs/authority.md",
    "config/chains.json","config/routes.json","config/provenance.json",
    "tools/dydx_dump.go","tools/r2-requirements.txt","tools/requirements.txt",
    *[f"tools/{i}.py" for i in (
        "address","audit_networks","broker_smoke","build_daemon","cctp_sample","chain_lab","events","ibc_lab","ibc_sample","node","packet","proofs",
        "packet_state","relay","relay_host","replica","route","seed","seed_authority","self_relay","soak","storage","update_client","writer_backup")],
    "extension/src/secp256k1.d.ts",
    *[f"extension/src/{i}.ts" for i in ("adr36","authority","cache","client","key","portfolio","readers","relay","schema","sdk","views","wire")],
    *[f"extension/tests/{i}.mjs" for i in ("chain","ibc-lab","ibc-sample","cctp-sample","sample","history-lab","evm-lab")],
    "deploy/jetstream/BLOCKS.json","deploy/jetstream/OBSERVATIONS.json",
    "deploy/ansible/hosts.example.yml","deploy/ansible/nodes.yml","deploy/ansible/site.yml",
    *[f"deploy/ansible/templates/{i}.j2" for i in ("nats.conf","node","service","timer")],
    *[f"deploy/ansible/env/{i}.env.example" for i in (
        "aggregate","archive","audit","broker","checkpoint","comet","evm","forward","iris","replica","solana","tunnel")],
    "deploy/monitoring/dashboard.json","deploy/monitoring/prometheus.yml","deploy/monitoring/rules.yml",
    "deploy/issuer/worker.mjs","deploy/issuer/wrangler.example.toml",
    *[f"deploy/cloudflare/{i}" for i in ("main.tf","backup.tf","policy.tf","retention.tf",
                                       "fleet.tfvars.json.example","launch.tfvars.json.example")],
]

LAUNCH = b'''#!/bin/sh
set -eu
root=$(CDPATH="" cd -- "$(dirname -- "$0")" && pwd)
export INDEXER_BIN_DIR="$root/bin"
export PATH="$INDEXER_BIN_DIR:$PATH"
cd "$root"
exec "${INDEXER_PYTHON:-python3}" -EBs tools/chain_lab.py "$@"
'''

DEMO = b'''#!/bin/sh
set -eu
root=$(CDPATH="" cd -- "$(dirname -- "$0")" && pwd)
if [ "$#" != 0 ]; then
    echo "Usage: ./demo" >&2
    exit 2
fi
if [ -f "$root/wallet/manifest.json" ]; then
    printf '%s\\n' 'Chrome > Extensions > Developer mode > Load unpacked' "$root/wallet"
    echo 'Open Cosmos Indexer and choose Try demo accounts.'
fi
echo 'Synthetic accounts only. Stop with Ctrl-C.'
export EDGE_PORT=8080
exec "$root/bin/cosmos-edge" demo
'''


def demo_files(root, tools):
    path = tools/"wallet"
    require(path.is_dir() and path.resolve() == tools.resolve()/"wallet",
            "build a local demo wallet first")
    files = wallet_files(path, root/"extension/src")
    config = json.loads((path/"config.json").read_bytes())
    manifest = json.loads((path/"manifest.json").read_bytes())
    require(config["api"] == config["cdn"] == "http://127.0.0.1:8080" and
            not any(config.get(k) for k in ("backup","auth","relayHost","proofs")) and
            manifest["permissions"] == ["sidePanel"] and
            manifest["host_permissions"] == ["http://127.0.0.1/*"],
            "expected a loopback demo wallet with no extra permissions")
    return files


def pack(root, tools, revision, output, with_wallet=False):
    require(re.fullmatch(r"[a-f0-9]{40}",revision),"expected full source revision")
    version = tomllib.loads((root/"Cargo.toml").read_text())["package"]["version"]
    output.parent.mkdir(exist_ok=True,parents=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        target=Path(tmp)/output.name
        checks={}
        with target.open("wb") as out, GzipFile("",mode="wb",fileobj=out,mtime=0,compresslevel=6) as gz, \
             taropen(fileobj=gz,mode="w|") as archive:
            def add(name,data,executable=False):
                require(name not in checks and not name.startswith("/") and ".." not in Path(name).parts,
                        "duplicate or invalid package path")
                entry=TarInfo(f"{PREFIX}/{name}")
                entry.size=len(data)
                entry.mode=0o755 if executable else 0o644
                archive.addfile(entry,BytesIO(data))
                checks[name]=sha256(data).hexdigest()

            def content(base,file):
                path=base/file
                require(path.is_file() and path.resolve()==base.resolve()/file, "missing or linked input "+file)
                return path.read_bytes()

            add("BUILD.json",canonical(dict(version=version,commit=revision,platform="linux-amd64",
                      source="https://github.com/iqlusioninc/cosmos-indexer/tree/"+revision))+b"\n")
            guide = content(root,"docs/linux.md")
            for doc in (b"relay.md", b"operations.md", b"sdk.md", b"routing.md"):
                guide = guide.replace(b"]("+doc, b"](docs/"+doc)
            add("README.md",guide)
            add("lab",LAUNCH,True)
            add("demo",DEMO,True)
            add("cosmos-self-relay",launcher("bin"),True)
            if with_wallet:
                add("examples/portfolio.mjs",content(root,"extension/examples/portfolio.mjs").replace(b"../dist/",b"../wallet/"))
                for name in demo_files(root, tools):
                    add("wallet/"+name,content(tools,"wallet/"+name))
            for file in sorted(FILES):
                add(file,content(root,file))
            for name in sorted(BINS):
                data=content(tools,name)
                require(data[:6]==bytes.fromhex("7f454c460201") and data[18:20]==b"\x3e\x00"
                        and os.access(tools/name,os.X_OK),"expected Linux AMD64 executable "+name)
                add("bin/"+name,data,True)
            add("SHA256SUMS","".join(f"{digest}  {name}\n" for name,digest in sorted(checks.items())).encode())
        checksum=sha256(target.read_bytes()).hexdigest()
        os.replace(target,output)
    return checksum


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binaries",type=Path)
    parser.add_argument("revision")
    parser.add_argument("--with-wallet", action="store_true")
    args=parser.parse_args()
    result=pack(ROOT,args.binaries,args.revision,OUTPUT,args.with_wallet)+"  "+OUTPUT.name+"\n"
    OUTPUT.with_suffix(".gz.sha256").write_text(result)
    print(result,end="")
