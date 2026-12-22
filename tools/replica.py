"""Supervised replica boot. Replacing a stale DB preserves the old directory."""
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from storage import LOCAL_IDENTITY, R2, require, restore, sync_directory, verify_identity


def recover(store, binary, db, stream, public_key, first, last):
    require(0 <= last and 0 <= first <= last + 1, "unexpected stream bounds")
    seq = 0
    if db.exists():
        require(db.is_dir() and not db.is_symlink(), "unexpected replica path")
        require(all(not (db / name).is_symlink() for name in ("data.mdb", "lock.mdb")),
                "unexpected LMDB link")
        if (db / "data.mdb").is_file():
            check = subprocess.run([binary, "inspect"], text=True, capture_output=True,
                                   env=dict(os.environ, EDGE_DB=str(db)), timeout=30)
            if check.returncode == 0:
                seq = json.loads(check.stdout)["seq"]
                if seq:
                    payload = verify_identity(db / LOCAL_IDENTITY, stream, public_key)
                    require(seq >= payload["snapshot_seq"], "replica rolled back below its signed checkpoint")
            elif any(kind in check.stderr for kind in ("MDB_INVALID:", "MDB_CORRUPTED:", "MDB_PAGE_NOTFOUND:")):
                print("Unreadable LMDB. Preserving it until verified replacement.", file=sys.stderr)
            else:
                # Permissions, incompatible schemas and resource errors need
                # intervention. A replacement cannot resolve those conditions.
                check.check_returncode()
        else:
            require(not any(db.iterdir()), "unrecognized replica directory")
    require(seq <= last, "replica ahead of log, verify stream identity")
    if seq and seq + 1 >= first:
        return seq
    stage = db.with_name(db.name + f".new-{time.time_ns()}")
    manifest = restore(store, binary, stage, stream, public_key, minimum=max(1, seq, first - 1), maximum=last)
    restored = manifest["snapshot_seq"]
    old = db.with_name(db.name + f".previous-{seq}-{time.time_ns()}")
    if db.exists():
        db.rename(old)
    try:
        stage.rename(db)
    except OSError:
        if old.exists():
            old.rename(db)
        raise
    sync_directory(db.parent)
    return restored


def main():
    db = Path(os.environ["EDGE_DB"])
    db.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Keep the lock through exec. Only the supervised reader may swap this DB.
    lock = db.with_name(db.name + ".replica-lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    os.set_inheritable(lock.fileno(), True)
    binary = os.getenv("EDGE_BINARY", "cosmos-edge")
    bridge = os.getenv("STREAM_BINARY", "cosmos-stream")
    first, last = map(int, subprocess.check_output([bridge, "bounds"], timeout=30).split())
    recover(R2(os.environ["R2_BUCKET"]), binary, db, os.environ["EDGE_STREAM"],
            os.environ["CHECKPOINT_PUBLIC_KEY"], first, last)
    os.execvp(bridge, [bridge, "replica"])


if __name__ == "__main__":
    main()
