"""Back up and recover the private writer on a protected filesystem.

Store completed directories in an encrypted, access-controlled backup system.
No public bucket or network upload is used. Recovery always stages a fresh tree.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import time

from storage import ARCHIVE, canonical, require, signature, sync_directory


KIND = "cosmos-indexer/private-writer/v1"
INDEX = "private-manifest.json"
AUDIT = r"chain-[1-9][0-9]*-[012]\.json"


def allowed(path):
    if path in ("origin/data.mdb", "registry.json"):
        return True
    return re.fullmatch("active/" + AUDIT, path) or any(
        re.fullmatch("archive/" + directory + "/" + pattern, path) for directory, pattern in ARCHIVE
    )


def transfer(source, destination=None):
    """Open once so that a concurrent upload may remove the source after open."""
    digest = hashlib.sha256()
    with source.open("rb") as src:
        if destination is None:
            return hashlib.file_digest(src, "sha256").hexdigest()
        destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with destination.open("xb") as dst:
            while chunk := src.read(1024 * 1024):
                digest.update(chunk)
                dst.write(chunk)
            dst.flush()
            os.fsync(dst.fileno())
    return digest.hexdigest()


def install(stage, target):
    for path, _, _ in os.walk(stage, topdown=False):
        sync_directory(path)
    require(not target.exists() and not target.is_symlink(), "use a fresh target path")
    stage.rename(target)
    sync_directory(target.parent)


def save(binary, db, archive, registry, audit, epoch, key, target):
    require(epoch and not target.exists() and not target.is_symlink(), "use an epoch and fresh backup path")
    require(registry.is_file() and not registry.is_symlink(), "missing private registry")
    for folder in [db, archive] + ([audit] if audit else []):
        require(folder.is_dir() and not folder.is_symlink(), "missing source directory")
        require(not target.resolve().is_relative_to(folder.resolve()), "keep backups outside live data")
    with TemporaryDirectory(dir=target.parent) as tmp:
        stage = Path(tmp)
        writer = json.loads(subprocess.check_output([binary, "copy-private", db, stage / "origin"]))
        digests = {"origin/data.mdb": transfer(stage / "origin/data.mdb"),
                   "registry.json": transfer(registry, stage / "registry.json")}
        sources = [(archive / directory, "archive/" + directory, rule) for directory, rule in ARCHIVE]
        if audit:
            sources.append((audit, "active", AUDIT))
        for source, prefix, pattern in sources:
            require(not source.is_symlink(), "unexpected source link")
            if not source.exists():
                continue
            for item in source.iterdir():
                if not re.fullmatch(pattern, item.name):
                    continue
                require(not item.is_symlink(), "unexpected backup input link")
                name = prefix + "/" + item.name
                if prefix == "archive/denoms" and int(item.stem[1:]) > writer["dictionary"]:
                    continue
                try:
                    digests[name] = transfer(item, stage / name)
                except FileNotFoundError:
                    # Successful immutable history uploads remove their local copy.
                    if prefix != "archive/history" or item.exists():
                        raise
        for version in range(1, writer["dictionary"] + 1):
            require(f"archive/denoms/v{version}.pb" in digests, "missing dictionary version, retry backup")
        payload = dict(kind=KIND, epoch=epoch, created=int(time.time()), writer=writer, files=digests)
        with (stage / INDEX).open("xb") as file:
            file.write(canonical(dict(payload=payload, signature=signature(payload, key))))
            file.flush()
            os.fsync(file.fileno())
        install(stage, target)
        return payload


def recover(backup, target, epoch, public_key):
    require(not target.exists() and not target.is_symlink(), "restore requires a fresh path")
    require(not target.resolve().is_relative_to(backup.resolve()), "keep the original backup intact")
    manifest = backup / INDEX
    require(not manifest.is_symlink() and manifest.stat().st_size < 64 << 20, "bad manifest")
    signed = json.loads(manifest.read_bytes())
    payload = signed["payload"]
    signature(payload, public_key, signed["signature"])
    require(payload["kind"] == KIND and epoch and payload["epoch"] == epoch, "wrong backup type or epoch")
    files = payload["files"]
    require({"registry.json", "origin/data.mdb", "archive/denoms/v1.pb"} <= files.keys(), "incomplete backup")
    with TemporaryDirectory(dir=target.parent) as tmp:
        stage = Path(tmp)
        for name, digest in files.items():
            require(allowed(name), "unexpected private backup entry")
            path = backup / name
            require(path.is_file() and path.resolve() == backup.resolve() / name, "unexpected backup link")
            require(transfer(path, stage / name) == digest, "private backup digest mismatch")
        install(stage, target)
    return payload


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--epoch", required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    backup = sub.add_parser("save")
    backup.add_argument("--db", type=Path, required=True)
    backup.add_argument("--archive", type=Path, required=True)
    backup.add_argument("--registry", type=Path, required=True)
    backup.add_argument("--audit", type=Path)
    backup.add_argument("--binary", default="cosmos-origin")
    restore = sub.add_parser("recover")
    restore.add_argument("--backup", type=Path, required=True)
    for cmd in (backup, restore):
        cmd.add_argument("--key", type=Path, required=True, help="Ed25519 private for save, public for recover")
        cmd.add_argument("--target", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "save":
        result = save(args.binary, args.db, args.archive, args.registry, args.audit,
                      args.epoch, args.key, args.target)
    else:
        result = recover(args.backup, args.target, args.epoch, args.key)
    print(json.dumps({k: result[k] for k in ("created", "epoch", "writer")}))


if __name__ == "__main__":
    main()
