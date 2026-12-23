"""Prepare a verified ICS-20 receive, acknowledgement, or unordered timeout.

The signing chain's local node is the trust anchor for channel state and its
on-chain Tendermint client. Both endpoints must be operator-configured.
"""
import argparse
import datetime
import hashlib
import json
import re
from pathlib import Path

from address import decode
from events import from_event

from proofs import fetch, request, b64, un64
from relay import build, number, binary
from storage import require


def timestamp_ns(text):
    match = re.fullmatch(r"([0-9T:-]+)(?:\.([0-9]{1,9}))?Z", text)
    require(match, "expected UTC consensus timestamp")
    dt = datetime.datetime.fromisoformat(match[1] + "+00:00")
    return int(dt.timestamp()) * 10**9 + int((match[2] or "").ljust(9, "0"))


def height_tuple(h):
    return tuple(int.from_bytes(number(h[x])) for x in ("revision_number", "revision_height"))


def timed_out(packet, height, time_ns):
    h = height_tuple(packet["timeout_height"])
    ts = int.from_bytes(number(packet["timeout_timestamp"]))
    return (h[1] != 0 and height_tuple(height) >= h) or (ts != 0 and time_ns >= ts)


def path(packet, src):
    side = "source" if src else "destination"
    return f"ports/{packet[side + '_port']}/channels/{packet[side + '_channel']}"


class Endpoint:
    def __init__(self, config):
        self.config = config
        self.network = config["network"]

    def get(self, path):
        return request(self.config["rest"].rstrip("/") + "/ibc/core/" + path)

    def channel(self, name):
        return "channel/v1/channels/" + name + "/ports/transfer"

    def check(self, name, other):
        info = self.get(self.channel(name))["channel"]
        require(info["state"] == "STATE_OPEN" and info["ordering"] == "ORDER_UNORDERED",
                "only open unordered channels are supported")
        peer = info["counterparty"]
        require(peer["port_id"] == "transfer" and peer["channel_id"] == other, "channel mismatch")
        hops = info["connection_hops"]
        require(len(hops) == 1 and re.fullmatch(r"connection-[0-9]+", hops[0]), "unsupported connection")
        connection = self.get("connection/v1/connections/" + hops[0])["connection"]
        require(connection["state"] == "STATE_OPEN" and int(connection["delay_period"]) == 0,
                "unsupported connection state or delay")
        client = connection["client_id"]
        require(re.fullmatch(r"07-tendermint-[0-9]+", client), "expected Tendermint client")
        remote = connection["counterparty"]
        require(binary(remote["prefix"]["key_prefix"]) == b"ibc", "unsupported store prefix")
        version = info["version"]
        if version.startswith("{"):
            version = json.loads(version)["app_version"]
        require(version == "ics20-1", "unsupported transfer channel version")
        return dict(client=client, connection=hops[0], other_client=remote["client_id"],
                    other_connection=remote["connection_id"])

    def consensus(self, client, network):
        base = "client/v1/"
        require(self.get(base + "client_status/" + client)["status"] == "Active",
                "client update or recovery required")
        state = self.get(base + "client_states/" + client)["client_state"]
        require(state["chain_id"] == network, "client tracks another network")
        h = state["latest_height"]
        revision, height = height_tuple(h)
        require(height > 1, "client not initialized")
        cs = self.get(base + f"consensus_states/{client}/revision/{revision}/height/{height}")["consensus_state"]
        return h, dict(network=network, height=str(height),
                       app_hash=binary(cs["root"]["hash"]).hex(), time_ns=timestamp_ns(cs["timestamp"]))

    def proof(self, header, key, absent):
        return fetch(self.config["rpc"], header, "ibc", key.encode(), absent)

    def live_commitment(self, packet):
        base = self.channel(packet["source_channel"])
        return binary(self.get(base + "/packet_commitments/" + packet["sequence"])["commitment"])

    def unreceived(self, packet):
        base = self.channel(packet["destination_channel"])
        return not self.get(base + "/packet_receipts/" + packet["sequence"])["received"]


def validate_route(source, dest, packet):
    seq = packet["sequence"]
    require(isinstance(seq, str) and any(number(seq)), "invalid packet sequence")
    for side in ("source", "destination"):
        require(packet[side + "_port"] == "transfer" and
                re.fullmatch("channel-(0|[1-9][0-9]*)", packet[side + "_channel"]), "expected ICS-20")
    require(source.network != dest.network and source.config["id"] != dest.config["id"], "same network")
    require(set(packet) == {"sequence", "source_port", "source_channel", "destination_port",
                           "destination_channel", "data", "timeout_height", "timeout_timestamp"}
            and set(packet["timeout_height"]) == {"revision_number", "revision_height"},
            "unexpected packet fields")
    require(isinstance(packet["timeout_timestamp"], str)
            and all(isinstance(v, str) for v in packet["timeout_height"].values()),
            "encode uint64 packet fields as decimal strings")
    a, b = packet["source_channel"], packet["destination_channel"]
    local, remote = source.check(a, b), dest.check(b, a)
    for endpoint, name, actual in [(source, a, local), (dest, b, remote)]:
        for field, value in (("channel", name), ("client", actual["client"]),
                             ("connection", actual["connection"])):
            require(endpoint.config.get(field, value) == value, f"route {field} changed")
    require(local["client"] == remote["other_client"] and local["connection"] == remote["other_connection"]
            and remote["client"] == local["other_client"] and remote["connection"] == local["other_connection"],
            "channels do not share a connection pair")
    return local, remote


def commitment(packet):
    prefix = number(packet["timeout_timestamp"]) + b"".join(number(n) for n in height_tuple(packet["timeout_height"]))
    require(any(prefix[:8] + prefix[16:]), "packet cannot expire")
    return hashlib.sha256(prefix + hashlib.sha256(binary(packet["data"])).digest()).digest()


def expired(packet, network, header):
    require(header["chain_id"] == network, "destination RPC mismatch")
    rev = re.search(r"-(\d+)$", network)
    tip = dict(revision_number=rev[1] if rev else "0", revision_height=header["height"])
    return timed_out(packet, tip, timestamp_ns(header["time"]))


def prepare(source, dest, packet, mode, signer, ack=None):
    require(mode in ("recv", "ack", "timeout") and (mode == "ack") == bool(ack), "wrong relay action")
    local, remote = validate_route(source, dest, packet)
    seq = packet["sequence"]
    receiving = mode == "recv"
    target, proving = (dest, source) if receiving else (source, dest)
    decode(signer, target.config["hrp"])
    height, header = target.consensus((remote if receiving else local)["client"], proving.network)
    require(source.live_commitment(packet) == commitment(packet), "packet commitment missing or changed")
    if mode != "ack":
        require(dest.unreceived(packet), "packet already received")
    if mode == "timeout":
        require(timed_out(packet, height, header["time_ns"]), "client has not reached timeout")
    if receiving:
        latest = request(dest.config["rpc"], {"jsonrpc": "2.0", "method": "block", "params": {}, "id": 1})
        require(not expired(packet, dest.network, latest["result"]["block"]["header"]), "packet has timed out")
    kind = {"recv": "commitments", "ack": "acks", "timeout": "receipts"}[mode]
    key = f"{kind}/{path(packet, receiving)}/sequences/{seq}"
    verified = proving.proof(header, key, mode == "timeout")
    if mode == "timeout":
        require(verified["absent"] and not un64(verified["value"]), "receipt present")
        # ValidateBasic requires a nonzero value even for unordered channels.
        # The keeper verifies the receipt absence proof for this sequence.
        msg = {"@type": "/ibc.core.channel.v1.MsgTimeout", "packet": packet, "proof_height": height,
               "proof_unreceived": verified["proof"], "next_sequence_recv": seq, "signer": signer}
    else:
        query = dict(proof=verified["proof"], proof_height=height)
        query["commitment" if receiving else "acknowledgement"] = verified["value"]
        msg = build(packet, query, signer, ack)
    return dict(chain_id=target.config["id"], network=target.network, message=msg)


def fee_amount(fee, gas):
    require(isinstance(fee,str) and type(gas) is int and 0 < gas < 2**64,
            "specify a positive --gas-limit and --fee")
    match = re.fullmatch(r"([1-9][0-9]{0,38})([a-zA-Z][a-zA-Z0-9/._:-]{2,127})", fee)
    require(match, "enter a positive fee in base units, for example 2500uatom")
    return {"denom": match[2], "amount": match[1]}


def unsigned(plan, fee, gas):
    amount = [fee_amount(fee,gas)]
    return {"body": {"messages": [plan["message"]], "memo": "", "timeout_height": "0",
                     "extension_options": [], "non_critical_extension_options": []},
            "auth_info": {"signer_infos": [], "fee": {"amount": amount, "gas_limit": str(gas),
                          "payer": "", "granter": ""}}, "signatures": []}


def priced(plan, fee_coin, gas_limit):
    envelope = unsigned(plan, fee_coin, gas_limit)
    fee = envelope["auth_info"]["fee"]
    review = dict(plan, fee=dict(fee["amount"][0], gas_limit=fee["gas_limit"]))
    return review, envelope


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["recv", "ack", "timeout"])
    parser.add_argument("route", type=argparse.FileType())
    parser.add_argument("packet", type=argparse.FileType())
    parser.add_argument("signer")
    parser.add_argument("--ack", help="raw acknowledgement, base64")
    parser.add_argument("--unsigned", action="store_true", help="Cosmos CLI tx envelope for offline signing")
    parser.add_argument("--write-unsigned", type=Path, help="also save the same message in a CLI tx")
    parser.add_argument("--gas-limit", type=int)
    parser.add_argument("--fee", help="one positive base-unit coin, such as 2500uatom")
    args = parser.parse_args()
    endpoints = json.load(args.route)
    item = json.load(args.packet)
    if "attributes" in item:
        item = from_event(item)
    plan = prepare(Endpoint(endpoints["source"]), Endpoint(endpoints["destination"]),
                   item, args.mode, args.signer, args.ack)
    if args.unsigned or args.write_unsigned or args.fee is not None or args.gas_limit is not None:
        plan, envelope = priced(plan, args.fee, args.gas_limit)
        if args.write_unsigned:
            with args.write_unsigned.open("x") as file:
                json.dump(envelope, file, indent=2)
        if args.unsigned:
            plan = envelope
    print(json.dumps(plan, indent=2))
