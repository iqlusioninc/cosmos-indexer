"""Signed LMDB checkpoint publication, verified boot, and immutable CDN objects.

R2 and local directories implement the same object contract. Snapshot buckets
must stay private. A separate credential publishes only public archive objects.
"""
import argparse
import base64
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import fcntl
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from threading import Event
import time
from urllib.parse import urlsplit

CACHE = "public, max-age=31536000, immutable"
PRIVATE = "private, no-store"
MANIFEST = "v2/latest.json"
LOCAL_IDENTITY = ".edge-checkpoint.json"
MAX_MANIFEST = 8192
PART_BYTES = 8 * 1024 * 1024
FRAME_BYTES = 8 * 1024 * 1024


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def map_bytes():
    value = os.environ.get("EDGE_MAP_GIB", "64")
    require(re.fullmatch(r"[1-9][0-9]{1,2}", value) and 64 <= int(value) <= 512,
            "EDGE_MAP_GIB must be a decimal integer from 64 to 512")
    return int(value) << 30


def max_index():
    return 40 * (map_bytes() // FRAME_BYTES) + 17


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def signature(payload, key, verify=None):
    with tempfile.TemporaryDirectory() as tmp:
        body = Path(tmp) / "data"
        body.write_bytes(canonical(payload))
        args = ["openssl", "pkeyutl", "-rawin", "-inkey", str(key), "-in", str(body)]
        if verify is None:
            return base64.b64encode(subprocess.check_output(args + ["-sign"])).decode()
        sig = Path(tmp) / "signature"
        sig.write_bytes(base64.b64decode(verify, validate=True))
        status = subprocess.run(args + ["-verify", "-pubin", "-sigfile", str(sig)],
                                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        require(status.returncode == 0, "invalid checkpoint signature")


HISTORY = re.compile(r"history/([0-9a-f]{64})\.pb\.zst")


def equivalent(key, stored, incoming):
    with stored.open("rb") as a, incoming.open("rb") as b:
        if hashlib.file_digest(a,"sha256").digest() == hashlib.file_digest(b,"sha256").digest():
            return True
    match = HISTORY.fullmatch(key)
    if not match:
        return False
    # The key addresses the decompressed Protobuf. Validate both bounded
    # decodings against the object name before accepting a different frame.
    try:
        check = subprocess.run([os.getenv("EDGE_BINARY","cosmos-edge"),"compare-history",
                                match[1],stored,incoming],stderr=subprocess.DEVNULL,timeout=10)
        return check.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


class Directory:
    def __init__(self, path):
        self.path = Path(path)
        self.destination = self.path.resolve().as_uri()

    def put(self, key, src, cache, replace=False):
        dest = self.path / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        temp = tempfile.NamedTemporaryFile(dir=dest.parent, delete=False)
        try:
            with temp, src.open("rb") as file:
                shutil.copyfileobj(file, temp)
                temp.flush()
                os.fsync(temp.fileno())
            try:
                if replace:
                    os.replace(temp.name, dest)
                else:
                    os.link(temp.name, dest)
            except FileExistsError:
                require(not dest.is_symlink(), "immutable object symlink")
                require(equivalent(key,dest,src), "immutable object conflict")
            sync_directory(dest.parent)
        finally:
            Path(temp.name).unlink(missing_ok=True)

    def get(self, key, target, limit):
        source = self.path / key
        require(source.stat().st_size <= limit, "oversized object")
        shutil.copyfile(source, target)

    def stream(self, key, output, size):
        with (self.path / key).open("rb") as source:
            require(os.fstat(source.fileno()).st_size == size, "wrong checkpoint size")
            checked = SizedWriter(output, size)
            shutil.copyfileobj(source, checked, 1024 * 1024)
            checked.finish()


class SizedWriter:
    """A non-seekable sink. Check the signed size even if the object changes."""
    def __init__(self, output, size):
        self.output = output
        self.remaining = size

    def write(self, data):
        require(len(data) <= self.remaining, "oversized download")
        n = self.output.write(data)
        require(n == len(data), "short checkpoint write")
        self.remaining -= n
        return n

    def finish(self):
        require(self.remaining == 0, "incomplete download")


class R2:
    def __init__(self, bucket):
        import boto3
        from boto3.s3.transfer import TransferConfig
        from botocore.config import Config
        from botocore.exceptions import IncompleteReadError, ReadTimeoutError, ResponseStreamingError
        self.stream_errors = (OSError, IncompleteReadError, ReadTimeoutError, ResponseStreamingError)
        endpoint = os.environ["R2_ENDPOINT"]
        parsed = urlsplit(endpoint)
        require(parsed.scheme == "https" and parsed.hostname and parsed.username is None
                and not parsed.query and not parsed.fragment and parsed.path in ("", "/"),
                "R2 requires an HTTPS origin without credentials")
        self.client = boto3.client("s3", region_name="auto", endpoint_url=endpoint,
                                   config=Config(retries={"max_attempts": 5, "mode": "standard"},
                                                 connect_timeout=5, read_timeout=30,
                                                 request_checksum_calculation="when_required",
                                                 response_checksum_validation="when_required"))
        self.transfer = TransferConfig(multipart_threshold=PART_BYTES, multipart_chunksize=PART_BYTES,
                                       max_io_queue=8, io_chunksize=1024 * 1024,
                                       preferred_transfer_client="classic")
        self.bucket = bucket
        self.destination = f"{endpoint.rstrip('/')}/{bucket}"

    def put(self, key, src, cache, replace=False):
        from botocore.exceptions import ClientError
        if key.startswith("v2/checkpoints/"):
            # Multipart transfers use immutable, digest-derived names.
            self.client.upload_file(str(src), self.bucket, key,
                                    ExtraArgs={"CacheControl": PRIVATE}, Config=self.transfer)
            return
        with src.open("rb") as data:
            opts = {} if replace else {"IfNoneMatch": "*"}
            if key.endswith(".pb.zst"):
                opts["ContentEncoding"] = "zstd"
            if key.endswith((".pb", ".pb.zst")):
                opts["ContentType"] = "application/x-protobuf"
            try:
                self.client.put_object(Bucket=self.bucket, Key=key, Body=data,
                                       CacheControl=cache, **opts)
            except ClientError as error:
                if replace or error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                    raise
                with tempfile.TemporaryDirectory() as tmp:
                    existing = Path(tmp) / "existing"
                    self.get(key, existing, 8 << 20 if HISTORY.fullmatch(key) else src.stat().st_size)
                    require(equivalent(key,existing,src), "immutable R2 object conflict")

    def get(self, key, target, limit):
        metadata = self.client.head_object(Bucket=self.bucket, Key=key)
        require(metadata["ContentLength"] <= limit, "oversized R2 object")
        self.client.download_file(self.bucket, key, str(target), Config=self.transfer)
        require(target.stat().st_size <= limit, "oversized R2 object")

    def stream(self, key, output, size):
        metadata = self.client.head_object(Bucket=self.bucket, Key=key)
        require(metadata["ContentLength"] == size, "wrong checkpoint size")
        etag = metadata["ETag"]
        require(isinstance(etag,str) and etag, "missing checkpoint version")
        # The decoder consumes a non-seekable pipe. Keep the next required
        # byte range in the window even when later downloads finish first.
        # Never let the downloader queue the whole object behind a slow disk.
        checked = SizedWriter(output, size)
        pending = deque()
        with ThreadPoolExecutor(max_workers=6) as pool:
            try:
                for start in range(0,size,PART_BYTES):
                    end = min(start + PART_BYTES, size) - 1
                    pending.append(pool.submit(self.part, key, etag, size, start, end))
                    if len(pending) >= 8:
                        checked.write(pending.popleft().result())
                while pending:
                    checked.write(pending.popleft().result())
            finally:
                for request in pending:
                    request.cancel()
        checked.finish()

    def part(self, key, etag, size, start, end):
        expected = end + 1 - start
        for attempt in range(3):
            res = self.client.get_object(Bucket=self.bucket, Key=key, IfMatch=etag,
                                         Range=f"bytes={start}-{end}")
            body = res["Body"]
            try:
                require(res["ResponseMetadata"]["HTTPStatusCode"] == 206
                        and res["ContentLength"] == expected and res.get("ETag") == etag
                        and res.get("ContentRange") == f"bytes {start}-{end}/{size}",
                        "invalid checkpoint range")
                # botocore retries failures before it hands back a response.
                # Retry a truncated response only while no bytes from this
                # range have been sent to the restore process.
                try:
                    data = body.read()
                    if len(data) != expected:
                        raise OSError("truncated checkpoint range")
                    return data
                except self.stream_errors:
                    if attempt == 2:
                        raise
            finally:
                body.close()
            time.sleep(.1 * 2**attempt)


def run(binary, db, *args):
    return subprocess.check_output([binary, *args], text=True,
                                   env=dict(os.environ, EDGE_DB=str(db))).strip()


def publish(store, binary, db, stream, key):
    limit = map_bytes()
    require((db / "data.mdb").is_file(), "source database missing")
    with tempfile.TemporaryDirectory() as tmp:
        file = Path(tmp) / "snapshot.zst"
        index = Path(tmp) / "snapshot.idx"
        seq, digest = run(binary, db, "snapshot", file, index).split()
        require(int(seq) > 0, "refusing to publish empty replica")
        require(57 <= index.stat().st_size <= max_index(), "invalid checkpoint index")
        require(0 < file.stat().st_size <= limit, "invalid checkpoint size")
        index_hash = hashlib.sha256(index.read_bytes()).hexdigest()
        payload = dict(schema=2, snapshot_seq=int(seq), sha256=digest, index_sha256=index_hash,
                       size=file.stat().st_size, created=int(time.time()), stream=stream)
        manifest = Path(tmp) / "manifest"
        manifest.write_bytes(canonical(dict(payload=payload, signature=signature(payload, key))))
        store.put(f"v2/checkpoints/{digest}.lmdb.zst", file, PRIVATE)
        store.put(f"v2/checkpoints/{index_hash}.idx", index, PRIVATE)
        store.put(MANIFEST, manifest, PRIVATE, replace=True)
        return payload


def verify_identity(manifest, stream, key):
    require(manifest.is_file() and not manifest.is_symlink() and manifest.stat().st_size <= MAX_MANIFEST,
            "replica identity missing or invalid")
    signed = json.loads(manifest.read_bytes())
    payload = signed["payload"]
    signature(payload, key, signed["signature"])
    require(stream and payload["stream"] == stream and payload["schema"] == 2, "snapshot identity mismatch")
    require(type(payload["snapshot_seq"]) is int and payload["snapshot_seq"] > 0, "bad snapshot sequence")
    return payload


def sync_directory(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def restore(store, binary, db, stream, key, minimum=1, max_age=10800, maximum=None):
    limit = map_bytes()
    require(not db.exists(), "restore requires a new directory")
    db.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=db.parent) as tmp:
        manifest = Path(tmp) / "manifest"
        store.get(MANIFEST, manifest, MAX_MANIFEST)
        payload = verify_identity(manifest, stream, key)
        seq, digest, size = payload["snapshot_seq"], payload["sha256"], payload["size"]
        require(maximum is None or seq <= maximum, "checkpoint ahead of stream")
        require(1 <= minimum <= seq and -30 <= time.time() - payload["created"] <= max_age,
                "old or future checkpoint")
        require(re.fullmatch("[0-9a-f]{64}", digest) and type(size) is int and 0 < size <= limit,
                "bad snapshot descriptor")
        snapshot = f"v2/checkpoints/{digest}.lmdb.zst"
        staged = Path(tmp) / "unpacked"
        if "index_sha256" in payload:
            index_hash = payload["index_sha256"]
            require(re.fullmatch("[0-9a-f]{64}", index_hash), "bad index descriptor")
            index = Path(tmp) / "snapshot.idx"
            store.get(f"v2/checkpoints/{index_hash}.idx", index, max_index())
            require(hashlib.sha256(index.read_bytes()).hexdigest() == index_hash, "bad index digest")
            # The child authenticates each compressed frame against the index
            # before decoding it. A partial object cannot pass the final hash.
            args = [binary, "restore-stream", digest, str(seq), index, index_hash]
            with subprocess.Popen(args, stdin=subprocess.PIPE, env=dict(os.environ, EDGE_DB=str(staged))) as proc:
                with proc.stdin as pipe:
                    # Reduce context switches for the transfer manager's MiB
                    # writes. Restricted service users can keep the OS default.
                    try:
                        fcntl.fcntl(pipe, fcntl.F_SETPIPE_SZ, 1024 * 1024)
                    except (AttributeError, OSError):
                        pass
                    store.stream(snapshot, pipe, size)
                if proc.wait():
                    raise subprocess.CalledProcessError(proc.returncode, args)
        else:
            # Old signed checkpoints only authenticate the whole object.
            require("EDGE_RESTORE_RESERVE_MIB" not in os.environ,
                    "a restore reserve requires an indexed checkpoint")
            file = Path(tmp) / "snapshot.zst"
            store.get(snapshot, file, size)
            require(file.stat().st_size == size, "incomplete download")
            run(binary, staged, "restore", file, digest, str(seq))
        # Install the original signed identity with the database. A restarted
        # supervisor can validate its epoch even when R2 is unavailable.
        with (staged / LOCAL_IDENTITY).open("xb") as marker:
            marker.write(manifest.read_bytes())
            marker.flush()
            os.fsync(marker.fileno())
        sync_directory(staged)
        staged.rename(db)
        sync_directory(db.parent)
        return payload


ARCHIVE = (
    ("denoms", r"v[1-9][0-9]*\.pb"),
    ("proofs", r"[a-f0-9]{64}\.json"),
    ("history", r"[a-f0-9]{64}\.pb\.zst"),
)


def receipt_path(store, root):
    return root / ".published" / hashlib.sha256(store.destination.encode()).hexdigest()


def identity(file):
    state = file.lstat()
    return state.st_dev, state.st_ino, state.st_size, state.st_mtime_ns, state.st_ctime_ns


def publish_object(store, journal, directory, file, validated=None):
    key = f"{directory}/{file.name}"
    stamp = identity(file)
    if journal and directory != "history":
        receipt = journal.path / key
        require(not receipt.is_symlink(), "archive receipt symlink")
        previous = identity(receipt) if receipt.exists() else None
        # Cache only a previously checked pair, scoped to the destination.
        if previous and validated is not None and validated.get(receipt) == (stamp, previous):
            return 0
        with file.open("rb") as data:
            digest = hashlib.file_digest(data, "sha256").digest()
        if previous:
            require(receipt.read_bytes() == digest, "immutable archive changed after publication")
            if validated is not None and len(validated) < 16384:
                validated[receipt] = stamp, previous
            return 0
    store.put(key, file, CACHE)
    if journal:
        require(stamp == identity(file), "archive file replaced during upload")
        if directory == "history":
            file.unlink()
        else:
            with tempfile.TemporaryDirectory() as tmp:
                marker = Path(tmp) / "digest"
                marker.write_bytes(digest)
                journal.put(key, marker, PRIVATE)
                if validated is not None and len(validated) < 16384:
                    validated[receipt] = stamp, identity(receipt)
    return 1


def archive_files(path, pattern):
    with os.scandir(path) as entries:
        for entry in entries:
            if re.fullmatch(pattern, entry.name) and entry.is_file(follow_symlinks=False):
                yield Path(entry.path)


def upload_archive(store, root, spool=False, directories=None, *, workers=8, validated=None, stop=None):
    """Never scan the private DB or snapshot namespace.

    A spool receipt commits only after the object store has acknowledged the
    immutable bytes. Losing a receipt is safe. An interrupted upload retries.
    """
    require(root.is_dir() and not root.is_symlink(), "invalid archive root")
    require(1 <= workers <= 16, "expected 1–16 history workers")
    if spool and isinstance(store, Directory):
        require(root.resolve() != store.path.resolve(), "spool and destination must be separate")
    journal = Directory(receipt_path(store, root)) if spool else None
    if journal:
        require(not journal.path.is_symlink() and not journal.path.parent.is_symlink(), "receipt journal symlink")
    count = 0
    for directory, pattern in ARCHIVE:
        path = root / directory
        if path.is_symlink() or not path.is_dir() or (directories is not None and directory not in directories):
            continue
        if journal:
            require(not (journal.path / directory).is_symlink(), "receipt directory symlink")
        files = archive_files(path, pattern)
        if directory != "history" or workers == 1:
            for file in files:
                if stop and stop.is_set():
                    break
                count += publish_object(store, journal, directory, file, validated)
        else:
            # Limit pending futures even during a multi-million page backfill.
            with ThreadPoolExecutor(max_workers=workers) as executor:
                while not stop or not stop.is_set():
                    batch = list(islice(files, workers * 2))
                    if not batch:
                        break
                    count += sum(executor.map(lambda f: publish_object(store, journal, "history", f), batch))
    return count


def follow_archive(store, root, *, workers=8, stop=None):
    # A new dictionary can hold up block publication. Give each namespace
    # its own watcher so a backlog of history pages cannot starve that gate.
    require(1 <= workers <= 16, "expected 1–16 history workers")
    stop = stop or Event()

    def watch(directory):
        validated, previous, refresh, recheck = {}, None, 0, False
        path = root / directory
        try:
            while not stop.is_set():
                now = time.monotonic()
                if now >= refresh:
                    previous, refresh = None, now + 60
                stamp = identity(path) if path.exists() else None
                # Two renames can share a directory timestamp. Repeat once
                # after a quiet poll to catch a file added during the scan.
                changed = stamp != previous
                if stamp and (changed or recheck):
                    n = upload_archive(store, root, True, {directory}, workers=workers,
                                       validated=validated, stop=stop)
                    if n:
                        print(f"published {n} {directory} objects", flush=True)
                previous, recheck = stamp, changed
                stop.wait(.1)
        finally:
            stop.set()

    with ThreadPoolExecutor(max_workers=len(ARCHIVE)) as executor:
        tasks = [executor.submit(watch, directory) for directory, _ in ARCHIVE]
        try:
            for task in tasks:
                task.result()
        finally:
            stop.set()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["publish", "restore", "archive"])
    parser.add_argument("--directory", type=Path, help="local object store for testing")
    parser.add_argument("--binary", default=os.getenv("EDGE_BINARY", "cosmos-edge"))
    parser.add_argument("--db", type=Path, default=Path(os.getenv("EDGE_DB", "./data")))
    parser.add_argument("--stream", default=os.getenv("EDGE_STREAM", "BLOCKS"))
    parser.add_argument("--key", type=Path, help="private for publish, public for restore")
    parser.add_argument("--minimum", type=int, default=1)
    parser.add_argument("--root", type=Path)
    parser.add_argument("--spool", action="store_true", help="remove uploaded history from the local spool")
    parser.add_argument("--follow", action="store_true", help="continuously drain the archive spool")
    parser.add_argument("--workers", type=int, default=os.getenv("ARCHIVE_WORKERS", "8"),
                        help="concurrent history uploads, 1–16")
    args = parser.parse_args()
    require(not args.follow or args.action == "archive" and args.spool, "--follow requires archive --spool")
    store = Directory(args.directory) if args.directory else R2(os.environ["R2_BUCKET"])
    if args.action == "archive":
        require(args.root and args.root.is_dir(), "missing archive root")
        if args.follow:
            return follow_archive(store, args.root, workers=args.workers)
        print(upload_archive(store, args.root, args.spool, workers=args.workers))
        return
    require(args.key, "specify an Ed25519 PEM file with --key")
    values = (store, args.binary, args.db, args.stream, args.key)
    print(json.dumps(publish(*values) if args.action == "publish"
                     else restore(*values, minimum=args.minimum)))


if __name__ == "__main__":
    main()
