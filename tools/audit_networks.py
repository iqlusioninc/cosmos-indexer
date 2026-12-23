"""Sample two consecutive committed blocks per network, sequentially.

Run with either public directory proxies or a private file mapping numeric
chain IDs to trusted RPC and optional gRPC endpoints. Emit only counts and
failure categories, never provider URLs, response bodies or wallet addresses.
"""
import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT/"config"
COUNTS = ("chain_id", "height", "transactions", "block_events", "bank_keys_seen",
          "bank_keys_sampled", "balance_comparisons", "journey_updates")


def directory(config=CONFIG):
    profiles = json.loads((config/"chains.json").read_bytes())["chains"]
    manifest = json.loads((config/"provenance.json").read_bytes())
    provenance = manifest["chains"]
    targets = {}
    for entry in provenance:
        name, key = entry["name"], entry["id"]
        if not re.fullmatch("[a-z0-9-]+", name) or key in targets:
            raise ValueError("invalid registry binding")
        targets[key] = {"rpc":"https://rpc.cosmos.directory/"+name}
    if set(targets) != {row["id"] for row in profiles}:
        raise ValueError("candidate and provenance IDs differ")
    for historical in manifest.get("historical_only",[]):
        key = historical["id"]
        if key not in targets or any(row["id"]==key and (row["enabled"] or row["channels"]) for row in profiles):
            raise ValueError("invalid historical chain record")
        del targets[key]
    return targets


def classify(message):
    for text, cause in (
        ("wallet and bank disagree", "balance_mismatch"),
        ("holder and bank disagree", "balance_mismatch"),
        ("unexpected RPC network", "wrong_network"),
        ("node is catching up", "catching_up"),
        ("noncontiguous blocks", "parent_mismatch"),
        ("changed height", "height_mismatch"),
        ("RPC abci_query failed", "state_unavailable"),
        ("RPC block_results failed", "results_unavailable"),
        ("RPC block failed", "block_unavailable"),
        ("RPC status failed", "status_unavailable"),
        ("HTTP status", "http_error"),
        ("error sending request", "transport_error"),
        ("failed to lookup address", "transport_error"),
        ("error decoding response body", "invalid_response"),
        ("holder query failed", "holder_query_failed"),
        ("block decoding failed", "block_decode_failed"),
        ("bank event decoding failed", "bank_event_failed"),
        ("bank observation failed", "bank_observation_failed"),
        ("wallet replay failed", "replay_failed"),
        ("missing parent hash", "missing_parent"),
    ):
        if text in message:
            return cause
    return "check_failed"


def sample(binary, config, chain, endpoint):
    if not isinstance(endpoint,dict) or not isinstance(endpoint.get("rpc"),str):
        raise ValueError("expected rpc for every target")
    env = dict(os.environ)
    for key in ("SOURCE_GRPC","COMET_BASE64_EVENTS"):
        env.pop(key, None)
    env["SOURCE_RPC"] = endpoint["rpc"]
    if "grpc" in endpoint:
        env["SOURCE_GRPC"] = endpoint["grpc"]
    if "legacy" in endpoint:
        if type(endpoint["legacy"]) is not bool:
            raise ValueError("expected a boolean legacy flag")
        env["COMET_BASE64_EVENTS"] = str(int(endpoint["legacy"]))
    cmd = [binary,"audit-block",config/"chains.json",str(chain)]
    if "height" in endpoint:
        cmd.append(str(endpoint["height"]))
    try:
        result = subprocess.run(cmd,capture_output=True,env=env,timeout=55)
    except subprocess.TimeoutExpired:
        return {"chain_id":chain,"status":"timeout"}
    if result.returncode:
        return {"chain_id":chain,"status":classify(result.stderr.decode(errors="replace"))}
    fields = json.loads(result.stdout)
    selection = fields.get("selection","events")
    if (selection not in ("events","holders") or selection=="holders" and endpoint.get("height")!="holders"
            or fields.get("chain_id") != chain or any(type(fields.get(k)) is not int or fields[k]<0 for k in COUNTS)
            or fields["bank_keys_sampled"] != min(fields["bank_keys_seen"],2)
            or fields["balance_comparisons"] != fields["bank_keys_sampled"] * 2):
        raise ValueError("unexpected audit result")
    status = "matched" if fields["balance_comparisons"] else "no_bank_events"
    if selection=="holders":
        status = "matched_holders" if fields["balance_comparisons"] else "no_holders"
    return {**{k:fields[k] for k in COUNTS}, "status":status}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    group = cli.add_mutually_exclusive_group(required=True)
    group.add_argument("--directory",action="store_true",help="use public Cosmos Directory RPC proxies")
    group.add_argument("--endpoints",type=Path,help="JSON map of chain ID to rpc, optional grpc, legacy and height")
    cli.add_argument("--config",type=Path,default=CONFIG)
    cli.add_argument("--bin",type=Path,default=ROOT/"target/debug/cosmos-source")
    cli.add_argument("--report-only",action="store_true",help="allow unavailable networks and blocks with no bank events")
    pick = cli.add_mutually_exclusive_group()
    pick.add_argument("--active",action="store_true",help="prefer the busiest of 20 recent confirmed blocks")
    pick.add_argument("--with-holders",action="store_true",help="as --active, also check holders when there are no bank events")
    cli.add_argument("ids",type=int,nargs="*",help="subset of IDs, default all configured targets")
    args = cli.parse_args()
    targets = (directory(args.config) if args.directory else
               {int(k):v for k,v in json.loads(args.endpoints.read_bytes()).items()})
    ids = args.ids or sorted(targets)
    if not ids or len(set(ids))!=len(ids) or not set(ids)<=targets.keys():
        cli.error("expected unique IDs with configured endpoints")
    counts = Counter()
    total = 0
    for i,chain in enumerate(ids):
        if i and args.directory:
            time.sleep(2)
        endpoint = dict(targets[chain])
        if args.active or args.with_holders:
            endpoint.setdefault("height","holders" if args.with_holders else "active")
        report = sample(args.bin,args.config,chain,endpoint)
        counts[report["status"]] += 1
        total += report.get("balance_comparisons",0)
        print(json.dumps(report,sort_keys=True),flush=True)
    print(json.dumps({"selected":len(ids),"balance_comparisons":total,"results":dict(counts)},sort_keys=True))
    matched = counts["matched"] + counts["matched_holders"]
    if matched!=len(ids) and (not args.report_only or not matched or
            any(counts[k] for k in ("balance_mismatch","parent_mismatch","height_mismatch"))):
        raise SystemExit(1)


if __name__=="__main__":
    main()
