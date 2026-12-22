"""Build cost-model overrides from aggregate counters on one caught-up replica."""
import argparse
import json
import math
import os
from pathlib import Path
import re
import sys
import time

from soak import USAGE, advance, read, require
from storage import map_bytes, verify_identity


def observe(first, last, elapsed, min_summaries=50, sync_overhead_bytes=None, min_syncs=100):
    advance(first, last)
    require(set(first.usage) == USAGE == set(last.usage), "reader lacks budget metrics")
    require(math.isfinite(elapsed) and elapsed > 0, "invalid interval")
    require(last.seq > first.seq, "no new frames")
    require(min_summaries >= 0 and min_syncs >= 1, "invalid sample threshold")
    require(first.heights and all(last.heights[c] > h for c, h in first.heights.items()),
            "sample does not cover a block on every selected chain")
    before, after = first.usage, last.usage
    frame_bytes = after["frame_bytes_total"] - before["frame_bytes_total"]
    summaries = after["summaries_total"] - before["summaries_total"]
    syncs = last.syncs - first.syncs
    sync_bytes = after["sync_bytes_total"] - before["sync_bytes_total"]
    require(frame_bytes > 0 and after["lmdb_map_bytes"] > 0, "incomplete metrics")
    inputs = {"framesKBps": frame_bytes / elapsed / 1000}
    stats = {
        "seconds": round(elapsed, 3), "frames": last.seq - first.seq, "summaries": summaries,
        "syncs": syncs, "mean_sync_body_bytes": round(sync_bytes / syncs, 2) if syncs else None,
        "stream_opens": after["stream_opens_total"] - before["stream_opens_total"],
        "lmdb_file_bytes": after["lmdb_file_bytes"], "lmdb_map_bytes": after["lmdb_map_bytes"],
    }
    if summaries >= min_summaries:
        inputs["summaries"] = summaries / elapsed
    if sync_overhead_bytes is not None:
        require(sync_overhead_bytes >= 0, "invalid overhead")
        if syncs >= min_syncs:
            inputs["syncKB"] = (sync_bytes / syncs + sync_overhead_bytes) / 1000
    return inputs, stats


def archive_size(path, limit=1000):
    require(path.is_dir() and not path.is_symlink(), "invalid history directory")
    count, size = 0, 0
    with os.scandir(path) as entries:
        for item in entries:
            if (re.fullmatch(r"[a-f0-9]{64}\.pb\.zst", item.name)
                    and item.is_file(follow_symlinks=False)):
                length = item.stat(follow_symlinks=False).st_size
                require(length > 0, "empty history page")
                count += 1
                size += length
                if count >= limit:
                    break
    require(count, "no sealed history pages")
    return count, size / (count * 50)


def checkpoint_size(manifest, key, stream, seq):
    require(key and stream, "supply the pinned public key and stream for the manifest")
    data = verify_identity(manifest, stream, key)
    size = data.get("size")
    require(type(size) is int and 0 < size <= map_bytes() and data["snapshot_seq"] <= seq,
            "invalid checkpoint size or sequence")
    require(-30 <= time.time() - data["created"] <= 10800, "stale or future snapshot")
    return size / 1e9


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--chains", required=True, help="comma-separated registry IDs to require fresh")
    parser.add_argument("--duration", type=float, default=900)
    parser.add_argument("--interval", type=float, default=5)
    parser.add_argument("--age-ms", type=int, default=60000)
    parser.add_argument("--min-summaries", type=int, default=50)
    parser.add_argument("--min-syncs", type=int, default=100)
    parser.add_argument("--sync-overhead-bytes", type=int, help="add this per-response allowance to observed bodies")
    parser.add_argument("--history", type=Path, help="local sample of sealed .pb.zst history pages")
    parser.add_argument("--manifest", type=Path, help="local copy of the private v2/latest.json")
    parser.add_argument("--key", type=Path, help="public Ed25519 verification key")
    parser.add_argument("--stream", help="pinned checkpoint stream name")
    args = parser.parse_args()
    chains = {int(s) for s in args.chains.split(",")}
    require(0 < min(chains) <= max(chains) <= 65535 and 1 <= args.port <= 65535,
            "invalid reader selection")
    require(math.isfinite(args.duration) and args.duration > 0 and 0 < args.interval <= 5
            and args.age_ms > 0 and args.min_syncs >= 1 and args.min_summaries >= 0,
            "invalid observation settings")
    require(args.sync_overhead_bytes is None or args.sync_overhead_bytes >= 0, "invalid overhead")
    require(not args.manifest or (args.key and args.stream), "provide --key and --stream")
    first = last = read(args.port, chains, args.age_ms)
    start = time.monotonic()
    while (left := args.duration - (time.monotonic() - start)) > 0:
        time.sleep(min(args.interval, left))
        current = read(args.port, chains, args.age_ms)
        advance(last, current)
        last = current
    inputs, stats = observe(first, last, time.monotonic() - start, args.min_summaries,
                            args.sync_overhead_bytes, args.min_syncs)
    if args.history:
        stats["sampled_pages"], inputs["summaryBytes"] = archive_size(args.history)
    if args.manifest:
        inputs["checkpointGB"] = checkpoint_size(args.manifest, args.key, args.stream, last.seq)
    print(json.dumps(stats, sort_keys=True), file=sys.stderr)
    print(json.dumps(inputs, sort_keys=True, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
