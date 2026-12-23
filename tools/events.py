"""Recover the exact IBC event from a known height and hash, including pruned tx indexes."""
import argparse
import hashlib
import json
import os
import re
import time

from proofs import request, b64, un64, succeeded
from storage import require


def attributes(event):
    pairs = event["attributes"]
    result = {entry["key"]: entry.get("value", "") for entry in pairs if entry["key"].startswith("packet_")}
    require(len(result) == sum(1 for entry in pairs if entry["key"].startswith("packet_")),
            "duplicate packet attributes")
    return result


def payload(attrs, key):
    raw = attrs.get(key)
    encoded = attrs.get(key + "_hex")
    require(encoded or raw, "missing event bytes")
    data = bytes.fromhex(encoded) if encoded else raw.encode()
    require(not raw or raw.encode() == data, "conflicting event bytes")
    return b64(data)


def from_event(event):
    require(event["type"] == "send_packet", "expected send_packet")
    attrs = attributes(event)
    revision, height = attrs["packet_timeout_height"].split("-")
    return dict(sequence=attrs["packet_sequence"], source_port=attrs["packet_src_port"],
                source_channel=attrs["packet_src_channel"], destination_port=attrs["packet_dst_port"],
                destination_channel=attrs["packet_dst_channel"], data=payload(attrs, "packet_data"),
                timeout_height=dict(revision_number=revision, revision_height=height),
                timeout_timestamp=attrs["packet_timeout_timestamp"])


def pace():
    delay = os.getenv("AUDIT_RPC_DELAY_MS","0")
    require(re.fullmatch(r"[0-9]{1,5}",delay) and int(delay)<=10000, "invalid AUDIT_RPC_DELAY_MS")
    if int(delay):
        time.sleep(int(delay)/1000)


def transactions(config, height):
    require(type(height) is int and height > 0, "expected a positive height")
    def call(method):
        pace()
        return request(config["rpc"], dict(jsonrpc="2.0", id=1, method=method,
                       params={"height": str(height)}))["result"]
    block = call("block")["block"]
    header = block["header"]
    require(header["chain_id"] == config["network"] and int(header["height"]) == height,
            "block chain or height mismatch")
    receipts = call("block_results")
    txs = block["data"]["txs"] or []
    statuses = receipts["txs_results"] or []
    require(len(txs) == len(statuses) and int(receipts["height"]) == height, "wrong block results")
    for tx,status in zip(txs,statuses):
        yield hashlib.sha256(un64(tx)).hexdigest(),status


def matching(result, kind, source_channel, sequence, legacy):
    require(kind in ("send_packet", "write_acknowledgement"), "unsupported packet event")
    for event in result.get("events") or []:
        if event["type"] != kind:
            continue
        if legacy:
            event = dict(event, attributes=[
                dict(key=un64(a["key"]).decode(), value=un64(a.get("value", "")).decode())
                for a in event["attributes"]
            ])
        attrs = attributes(event)
        if source_channel and attrs["packet_src_channel"] != source_channel:
            continue
        if sequence is not None and int(attrs["packet_sequence"]) != sequence:
            continue
        yield event


def locate(config, height, kind, source_channel, destination_channel, sequence, legacy=False):
    """Find a unique successful transfer event even without a transaction index."""
    matches = []
    for tx_hash, result in transactions(config, height):
        if not succeeded(result):
            continue
        for event in matching(result,kind,source_channel,sequence,legacy):
            attrs = attributes(event)
            if (attrs["packet_dst_channel"] == destination_channel and
                    attrs["packet_src_port"] == attrs["packet_dst_port"] == "transfer"):
                matches.append((dict(height=str(height),hash=tx_hash),attrs))
    require(len(matches)==1, "expected one successful packet event on the selected route")
    return matches[0]


def extract(config, height, tx_hash, kind, source_channel=None, sequence=None, legacy=False):
    require(re.fullmatch("[0-9a-fA-F]{64}", tx_hash), "expected a transaction hash")
    matches = [status for digest,status in transactions(config,height) if digest == tx_hash.lower()]
    require(len(matches) == 1, "expected exactly one matching transaction")
    result = matches[0]
    require(succeeded(result), "transaction failed")
    events = list(matching(result,kind,source_channel,sequence,legacy))
    require(len(events) == 1, "expected one matching packet, specify --channel and --sequence")
    if "channel" in config:
        field = "packet_src_channel" if kind == "send_packet" else "packet_dst_channel"
        require(attributes(events[0])[field] == config["channel"], "wrong route channel")
    if kind == "send_packet":
        return from_event(events[0])
    return payload(attributes(events[0]), "packet_ack")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=["packet", "ack"])
    parser.add_argument("route", type=argparse.FileType())
    parser.add_argument("height", type=int, nargs="?")
    parser.add_argument("tx_hash", nargs="?")
    parser.add_argument("--journey", type=argparse.FileType(), help="references saved by the Transfers view")
    parser.add_argument("--channel", help="source channel")
    parser.add_argument("--sequence", type=int)
    parser.add_argument("--legacy", action="store_true", help="older Comet base64 event attributes")
    args = parser.parse_args()
    route = json.load(args.route)
    src = args.kind == "packet"
    if args.journey:
        require(not any([args.height,args.tx_hash,args.sequence,args.channel]),"use one reference source")
        record = json.load(args.journey)
        require(record["source_id"] == route["source"]["id"], "wrong route for this packet")
        receipt = record[args.kind]
        require(receipt, "receipt not yet available")
        args.height, args.tx_hash = int(receipt["height"]), receipt["hash"]
        args.sequence, args.channel = int(record["sequence"]), record["channel"]
    require(args.height and args.tx_hash, "provide a height and transaction hash or --journey")
    result = extract(route["source" if src else "destination"], args.height, args.tx_hash,
                     "send_packet" if src else "write_acknowledgement",
                     args.channel, args.sequence, args.legacy)
    print(json.dumps(result, indent=2) if src else result)
