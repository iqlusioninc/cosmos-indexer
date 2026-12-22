"""Cross-check real SimApp transfer states against a separate Rust reader."""
import json
import os
from pathlib import Path
import subprocess
import sys

from address import decode
from storage import require, run


def compare(work):
    expected = json.loads((work/"expected.json").read_bytes())
    chains, denoms, observations = [], [], []
    for item in expected:
        i = item["id"]
        chain = dict(id=i, network=item["network"], hrp="cosmos", coin_type=118,
                     bond="stake", adapter="adr038", enabled=True,
                     channels={"transfer/" + item["channel"]: 3-i})
        chains.append(chain)
        denoms.append(dict(denom_id=i, chain_id=i, raw_denom=item["denom"],
                           lifecycle="ACTIVE", symbol="STAKE", decimals=0))
        blocks = [json.loads(f.read_bytes()) for f in sorted((work/str(i)).glob("*.json"))]
        require(blocks and blocks[-1]["height"] == item["last"], "SDK callback stopped before chain tip")
        require(all(b["network"] == chain["network"] and b["chain_id"] == i for b in blocks),
                "wrong plugin identity")
        require(any(k["store"] == "bank" for b in blocks for k in b.get("changes", [])),
                "no SDK bank changes received")
        observations.extend(blocks)
    observations.sort(key=lambda b: (b["time_ms"], b["chain_id"], b["height"]))
    registry = work/"registry.json"
    registry.write_text(json.dumps(dict(chains=chains, dictionary=dict(version=1, entries=denoms))))
    edge = "target/debug/cosmos-edge"
    frames = subprocess.check_output(
        ["target/debug/cosmos-origin", registry, work/"writer", work/"archive"],
        input="".join(json.dumps(b)+"\n" for b in observations), text=True)
    require(len(frames.splitlines()) == len(observations), "missing indexer frames")
    frame_file = work/"frames.jsonl"
    frame_file.write_text(frames)
    db = work/"reader"
    seq = int(run(edge, db, "replay", frame_file))
    require(seq == len(observations), "incomplete replication")
    for item in expected:
        key = list(bytes.fromhex(run(edge, db, "key", "118", item["user"])))
        q = dict(addr_keys=[key], include_journeys=True, include_history=True)
        result = json.loads(subprocess.check_output([edge, "query"], input=json.dumps(q),
                            text=True, env=dict(os.environ, EDGE_DB=str(db))))
        require(result["global_seq"] == seq and result["history"][0]["entries"], "missing wallet history")
        values = [int.from_bytes(b["amount"]) for c in result["chains"] if c["chain_id"] == item["id"]
                  for b in c["balances"] if b["denom_id"] == item["id"]]
        require(values == [int(item["balance"])], "reader and SDK bank balances differ")
        journeys = {bytes(j["ibc_id"]).decode().split("/")[-1]: j for j in result["recent_journeys"]}
        require(not result["active_journeys"] and set(journeys) == {"1", "2"}, "incomplete transfer tracking")
        one, two = journeys["1"], journeys["2"]
        require(one["stage"] == "COMPLETED" and one["ibc_acknowledged"] and
                one["ibc_ack_height"] and one["ibc_ack_tx"] and one["ibc_send_height"],
                "incomplete receipt or acknowledgement references")
        require(two["stage"] == "TIMED_OUT" and two["ibc_send_tx"], "missing timeout")
    print(f"ADR-038 streamed {seq} committed blocks. Reader balances, history and both packet outcomes match.")


def audit(work, network, endpoint, height):
    require(endpoint.startswith("http://127.0.0.1:"), "test gateway must be local")
    chain = dict(id=1, network=network, hrp="cosmos", coin_type=118,
                 bond="stake", adapter="adr038", enabled=True)
    denom = dict(denom_id=1, chain_id=1, raw_denom="stake", lifecycle="ACTIVE", symbol="STAKE")
    registry, nodes, active = work/"registry.json", work/"nodes.json", work/"active"
    registry.write_text(json.dumps(dict(chains=[chain], dictionary=dict(version=1, entries=[denom]))))
    nodes.write_text(json.dumps({1: endpoint}))
    blocks = sorted((work/"1").glob("*.json"))
    require(blocks and json.loads(blocks[-1].read_bytes())["height"] == height, "incomplete SDK spool")
    day = json.loads(blocks[-1].read_bytes())["time_ms"] // 86_400_000
    env = dict(os.environ, AUDIT_DAY=str(day), AUDIT_ACTIVE_DIR=str(active), AUDIT_NODES=str(nodes),
               AUDIT_MINIMUM="10000", INDEXER_REGISTRY=str(registry), EDGE_ARCHIVE=str(work/"archive"))
    frames = work/"frames.jsonl"
    with frames.open("xb") as output:
        subprocess.run(["target/debug/cosmos-origin", registry, work/"origin", work/"archive"],
                       input=b"".join(file.read_bytes()+b"\n" for file in blocks), stdout=output, env=env, check=True)
    sample = json.loads((active/f"chain-1-{day%3}.json").read_bytes())["owners"]
    require(len(set(sample)) == 10000, "expected distinct active owners")
    edge = "target/debug/cosmos-edge"
    # Replay the exact same finalized frames in a fresh LMDB and compare
    # with real Cosmos SDK AllBalances responses at the same block height.
    for differences in (0, 1):
        db = work/f"replica-{differences}"
        if differences:
            key = list(bytes.fromhex(run(edge, db, "key", "118", decode(sample[0], "cosmos").hex())))
            records = list(map(json.loads, frames.read_text().splitlines()))
            balance = next(b for block in reversed(records) for change in block["changes"]
                           if change["addr_key"] == key for b in change["balances"] if b["denom_id"] == 1)
            balance["amount"][-1] ^= 1
            frames = work/"bad.jsonl"
            frames.write_text("".join(json.dumps(frame)+"\n" for frame in records))
        require(int(run(edge, db, "replay", frames)) == len(blocks), "incomplete replay")
        result = subprocess.run(["target/debug/cosmos-audit"], env=dict(env, EDGE_DB=str(db)),
                                capture_output=True, text=True, timeout=90)
        require(bool(result.stdout), "audit failed before producing counts: " + result.stderr)
        report = json.loads(result.stdout)
        require((result.returncode == 0) == (differences == 0) and report["passed"] == (differences == 0)
                and report["errors"] == 0 and report["matches"] == 10000 - differences
                and report["sampled"] == 10000 and report["differences"] == differences
                and report["first_height"] == report["last_height"] == height,
                "unexpected bank audit result " + result.stdout)
        print("Unmodified reader" if not differences else "Single modified amount", result.stdout.strip())


if __name__ == "__main__":
    if len(sys.argv) == 2:
        compare(Path(sys.argv[1]))
    else:
        audit(Path(sys.argv[1]), sys.argv[2], sys.argv[3], int(sys.argv[4]))
