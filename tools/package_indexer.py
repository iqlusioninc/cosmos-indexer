"""Package an explicit list of operator files and Linux x86-64 executables."""
import argparse
from gzip import GzipFile
from hashlib import sha256
from io import BytesIO
import os
from pathlib import Path
import re
from tarfile import TarInfo, open as taropen
import tempfile
import tomllib

from storage import canonical, require

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT/"target"/"cosmos-indexer-linux-amd64.tar.gz"
PREFIX = "cosmos-indexer"
BINS = ["cosmos-"+b for b in ("edge","origin","source","audit","stream","adr038","verify","header","update")]
FILES = [
    "LICENSE","SECURITY.md","edge.proto","Cargo.toml","Cargo.lock","services/jetstream/Cargo.lock",
    "services/adr038/go.mod","services/adr038/go.sum","services/proofs/go.mod","services/proofs/go.sum",
    "docs/linux.md","docs/operations.md","docs/protocol.md","docs/relay.md","docs/benchmarks.md",
    "examples/registry.json","examples/blocks.jsonl","examples/route.json","examples/public-sample.json",
    "examples/holder-sample.json",
    "config/chains.json","config/routes.json","config/provenance.json",
    "tools/dydx_dump.go","tools/r2-requirements.txt","tools/requirements.txt",
    *[f"tools/{i}.py" for i in (
        "address","audit_networks","broker_smoke","build_daemon","cctp_sample","chain_lab","events","ibc_lab","ibc_sample","node","packet","proofs",
        "packet_state","relay","relay_host","replica","route","seed","self_relay","soak","storage","update_client","writer_backup")],
    *[f"extension/src/{i}.ts" for i in ("cache","client","key","portfolio","readers","relay","schema","wire")],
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


def pack(root, tools, revision, output):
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
            add("README.md",content(root,"docs/linux.md"))
            add("lab",LAUNCH,True)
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
    args=parser.parse_args()
    result=pack(ROOT,args.binaries,args.revision,OUTPUT)+"  "+OUTPUT.name+"\n"
    OUTPUT.with_suffix(".gz.sha256").write_text(result)
    print(result,end="")
