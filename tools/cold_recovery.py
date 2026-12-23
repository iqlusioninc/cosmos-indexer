"""Time a fresh replica from supervisor launch to a checked wallet response.

Uses the ordinary signed R2 reader against an S3-shaped TLS loopback fixture,
a three-server TLS JetStream cluster, and the production bridge and HTTP API.
No cloud account or long-lived credentials are involved.
"""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

from broker_smoke import call, start_cluster, stop
from r2_integration import endpoint
from storage import MANIFEST, canonical, require, signature

ROOT=Path(__file__).resolve().parents[1]
BRIDGE=ROOT/"services/jetstream/target/release"
STREAM="synthetic-capacity-v1"
PORT=18080


def objects(dataset, info, key):
    path=dataset/"copy.zst"
    idx=dataset/"copy.idx"
    index_hash=hashlib.sha256(idx.read_bytes()).hexdigest()
    with path.open("rb") as f:
        digest=hashlib.file_digest(f,"sha256").hexdigest()
    require(digest==info["sha256"], "fixture does not match the checkpoint")
    payload=dict(schema=2,snapshot_seq=info["snapshot_seq"],sha256=digest,index_sha256=index_hash,
                 size=path.stat().st_size,created=int(time.time()),stream=STREAM)
    return {MANIFEST:canonical(dict(payload=payload,signature=signature(payload,key))),
            f"v2/checkpoints/{digest}.lmdb.zst":path,
            f"v2/checkpoints/{index_hash}.idx":idx.read_bytes()}


def measure(proc,db,info,started):
    tip=info["snapshot_seq"]+info["frames"]
    # SyncRequest.addr_keys with one 16-byte key. Decode the returned
    # portfolio with the extension's actual Protobuf implementation.
    sync=bytes([10,16])+bytes(info["key"])
    require(len(sync)==18,"invalid witness")
    restored=healthy=None
    last=info["snapshot_seq"]
    probe=0
    while time.monotonic()-started < 450:
        require(proc.poll() is None,"replica supervisor exited")
        if restored is None and (db/"data.mdb").is_file():
            restored=time.monotonic()-started
        time.sleep(.05)
        try:
            status,_=call(PORT)
        except ConnectionRefusedError:
            continue
        status_metrics,body=call(PORT,"/metrics")
        require(status in (200,503) and status_metrics==200,"unexpected readiness response")
        values=dict(line.split() for line in body.decode().splitlines()
                    if line.startswith("cosmos_edge_") and "{" not in line)
        seq=int(values["cosmos_edge_applied_seq"])
        require(last<=seq<=tip,"replica cursor diverged")
        last=seq
        if status==200:
            require(tip-seq<15,"premature health admission")
            if healthy is None:
                healthy=time.monotonic()-started
        elif tip-seq>500 and not probe:
            # Also verify the data plane gates the first read during replay.
            code,_=call(PORT,"/v1/sync",sync)
            require(code==503,"served a stale wallet during replay")
            probe+=1
        if seq==tip and status==200:
            code,data=call(PORT,"/v1/sync",sync)
            elapsed=time.monotonic()-started
            require(code==200 and restored is not None and healthy is not None,"wallet unavailable after replay")
            require(int(values["cosmos_edge_commits_total"])==info["frames"],"wrong frame count")
            subprocess.run(["node","tools/recovery_wallet.mjs",json.dumps(info)],
                           input=data,check=True,timeout=15)
            return dict(seq=seq,snapshot_installed_s=round(restored,3),health_s=round(healthy,3),
                        wallet_s=round(elapsed,3),tail_s=round(elapsed-restored,3),
                        checked_balances=25,checked_stale_read=bool(probe),
                        db_bytes=int(values["cosmos_edge_lmdb_file_bytes"]))
    raise TimeoutError(f"recovery timeout at {last} of {tip}")


def exercise(dataset, parents):
    info=json.loads((dataset/"recovery.json").read_bytes())
    with ExitStack() as stack:
        root=Path(stack.enter_context(TemporaryDirectory()))
        _,start,env=start_cluster(root,stack)
        with (dataset/"tail.bin").open("rb") as tail:
            subprocess.run([BRIDGE/"examples/seed_recovery"],env=dict(env("admin"),
                        SNAPSHOT_SEQ=str(info["snapshot_seq"])),stdin=tail,check=True,timeout=180)
        server,storage=stack.enter_context(endpoint(root))
        server.objects=objects(dataset,info,root/"checkpoint.key")
        for name,parent in parents:
            with TemporaryDirectory(dir=parent) as tmp:
                db=Path(tmp)/"reader"
                variables=dict(env("replica"),**storage)
                variables.update(EDGE_DB=str(db),EDGE_STREAM=STREAM,
                    EDGE_BINARY=str(ROOT/"target/release/cosmos-edge"),
                    STREAM_BINARY=str(BRIDGE/"cosmos-stream"),R2_BUCKET="private",
                    CHECKPOINT_PUBLIC_KEY=str(root/"checkpoint.pem"),
                    EDGE_CHECKPOINT_DIRECT="1" if name=="disk" else "0")
                started=time.monotonic()
                proc=start([sys.executable,"tools/replica.py"],variables)
                try:
                    result=measure(proc,db,info,started)
                    print("Recovery",json.dumps(dict(result,storage=name,accounts=info["accounts"],
                        frames=info["frames"],mutations=info["mutations"],
                        checkpoint_bytes=(dataset/"copy.zst").stat().st_size),sort_keys=True),flush=True)
                finally:
                    stop(proc)


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("dataset",type=Path,help="fresh BENCH_RECOVERY_DIR from lookup_benchmark")
    cli.add_argument("--disk",type=Path,help="scratch parent for a direct I/O replay")
    cli.add_argument("--memory",type=Path,help="operator-provided tmpfs scratch parent")
    args=cli.parse_args()
    parents=[(name,path.resolve(strict=True)) for name,path in (("disk",args.disk),("memory",args.memory)) if path]
    if not parents:
        cli.error("select at least one scratch parent")
    # Only use credentials, certificates and server addresses created here.
    with patch.dict(os.environ,{"PATH":os.environ["PATH"],"NO_PROXY":"127.0.0.1,localhost"},clear=True):
        exercise(args.dataset.resolve(strict=True),parents)


if __name__=="__main__":
    main()
