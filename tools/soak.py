"""Gate an uninterrupted replica soak using its loopback Prometheus counters."""
import argparse
from dataclasses import dataclass, field
import http.client
import json
import re
import time


def require(test, message):
    if not test:
        raise ValueError(message)


@dataclass(frozen=True)
class Sample:
    seq: int
    commits: int
    heights: dict
    max_lag: int
    syncs: int
    usage: dict = field(default_factory=dict)


USAGE = {"started_timestamp_ms", "summaries_total", "frame_bytes_total", "sync_bytes_total",
         "stream_opens_total", "lmdb_file_bytes", "lmdb_map_bytes"}


def metrics(body, now_ms, chains, max_age):
    values = {}
    heights = {}
    times = {}
    for line in body.splitlines():
        if not line.startswith("cosmos_edge_"):
            continue
        key, value = line[12:].split(" ", 1)
        label = re.fullmatch(r'(height|block_timestamp_ms)\{chain="(\d+)"\}', key)
        if label:
            rows = heights if label[1] == 'height' else times
            require(int(label[2]) not in rows, "duplicate chain metric")
            rows[int(label[2])] = int(value)
        elif key in USAGE or key in {"ready", "applied_seq", "commits_total", "lag_frames",
                     "heartbeat_age_ms", "sync_total", "future_observations_total"}:
            require(key not in values, "duplicate metric")
            values[key] = int(value)
            require(values[key] >= 0, "negative metric")
    require(values["ready"] == 1 and values["heartbeat_age_ms"] < 5000, "stale heartbeat")
    require(values["lag_frames"] < 15 and values["applied_seq"] > 0, "unhealthy log")
    require(values["future_observations_total"] == 0, "unsynchronized source clock")
    for chain in chains:
        require(heights.get(chain, 0) > 0 and chain in times, f"missing chain {chain}")
        require(-5000 <= now_ms - times[chain] < max_age, f"stale height on chain {chain}")
    return Sample(values["applied_seq"], values["commits_total"], {c:heights[c] for c in chains},
                  values["lag_frames"], values["sync_total"], {k:values[k] for k in USAGE if k in values})


def advance(before, after):
    require(before.usage.get("started_timestamp_ms") == after.usage.get("started_timestamp_ms"),
            "replica restarted")
    for key, value in before.usage.items():
        if key.endswith("_total"):
            require(after.usage.get(key, -1) >= value, "usage counter reset")
    require(after.seq >= before.seq and after.commits >= before.commits, "replica restarted")
    require(after.seq - before.seq == after.commits - before.commits, "cursor/commit discontinuity")
    require(after.syncs >= before.syncs, "sync counter reset")
    for chain, height in before.heights.items():
        require(after.heights.get(chain, 0) >= height, f"height regressed on {chain}")


def read(port, chains, age):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        connection.request("GET", "/metrics")
        response = connection.getresponse()
        require(response.status == 200, "scrape failed")
        body = response.read(1_048_577)
        require(len(body) <= 1_048_576, "oversized metrics response")
        return metrics(body.decode(), int(time.time()*1000), chains, age)
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--chains", required=True, help="comma-separated registry IDs")
    parser.add_argument("--duration", type=int, default=7*86400)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--age-ms", type=int, default=60000)
    parser.add_argument("--allow-idle", action="store_true")
    args = parser.parse_args()
    chains = {int(s) for s in args.chains.split(",")}
    require(min(chains) > 0 and args.duration > 0 and 0 < args.interval <= 5, "invalid probe")
    start = time.monotonic()
    first = last = read(args.port, chains, args.age_ms)
    worst, logged, samples = last.max_lag, start, 1
    while time.monotonic() - start < args.duration:
        time.sleep(args.interval)
        sample = read(args.port, chains, args.age_ms)
        advance(last, sample)
        samples += 1
        worst = max(worst, sample.max_lag)
        last = sample
        if time.monotonic() - logged >= 60:
            print(json.dumps(dict(seq=last.seq, lag=last.max_lag, samples=samples)), flush=True)
            logged = time.monotonic()
    require(all(last.heights[c] > first.heights[c] for c in chains), "chain stalled")
    require(args.allow_idle or last.syncs > first.syncs, "missing shadow traffic")
    print(json.dumps(dict(passed=True, duration_seconds=time.monotonic()-start,
                          chains=len(chains), samples=samples, peak_lag=worst,
                          syncs=last.syncs-first.syncs, commits=last.commits-first.commits)))


if __name__ == "__main__":
    main()
