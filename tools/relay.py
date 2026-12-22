"""Prepare one unsigned classic IBC message from packet and gRPC gateway JSON."""
import argparse
import base64
import hashlib
import json
import re


def number(value):
    if not re.fullmatch(r"0|[1-9][0-9]{0,19}", str(value)):
        raise ValueError("expected unsigned decimal")
    return int(value).to_bytes(8, "big")


def binary(value):
    data = base64.b64decode(value, validate=True)
    if not data:
        raise ValueError("empty bytes")
    return data


def build(packet, query, signer, ack=None):
    if not signer or not int.from_bytes(number(packet["sequence"]), "big"):
        raise ValueError("missing signer or packet sequence")
    for side in ("source", "destination"):
        if not re.fullmatch(r"channel-[0-9]+", packet[side + "_channel"]):
            raise ValueError("invalid channel")
        if not packet[side + "_port"]:
            raise ValueError("missing port")
    height = query["proof_height"]
    number(height["revision_number"])
    if not any(number(height["revision_height"])):
        raise ValueError("missing proof height")
    binary(query["proof"])
    timeout = packet["timeout_height"]
    prefix = (number(packet["timeout_timestamp"]) +
              number(timeout["revision_number"]) +
              number(timeout["revision_height"]))
    if not any(prefix[:8] + prefix[16:]):
        raise ValueError("missing timeout")
    data = binary(packet["data"])
    msg = dict(packet=packet, proof_height=height, signer=signer)
    if ack is None:
        expected = hashlib.sha256(prefix + hashlib.sha256(data).digest()).digest()
        if binary(query["commitment"]) != expected:
            raise ValueError("packet commitment mismatch")
        msg.update(proof_commitment=query["proof"])
        kind = "MsgRecvPacket"
    else:
        if binary(query["acknowledgement"]) != hashlib.sha256(binary(ack)).digest():
            raise ValueError("acknowledgement commitment mismatch")
        msg.update(acknowledgement=ack, proof_acked=query["proof"])
        kind = "MsgAcknowledgement"
    return {"@type": "/ibc.core.channel.v1." + kind, **msg}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("packet", type=argparse.FileType())
    parser.add_argument("query", type=argparse.FileType())
    parser.add_argument("signer")
    parser.add_argument("--ack", help="base64 raw acknowledgement from write_acknowledgement")
    args = parser.parse_args()
    print(json.dumps(build(json.load(args.packet), json.load(args.query),
                           args.signer, args.ack), indent=2))
