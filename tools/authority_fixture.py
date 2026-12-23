"""Reproduce the synthetic, unsigned two-rotation demo and test inputs."""
import base64
import hashlib
import json
from pathlib import Path

from address import encode
from seed_authority import blob, pubkey, record, wrapped
from storage import canonical

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "examples/authority.jsonl"
KEYS = [
    "AxuExVZ7EmRAmV0+1aq6BWXXHhg0YEgZ/5wX9enV3QeP",
    "Ak1LbNE2EDLKm9KuudkAqk1F2erYCslCM3TEUaclTQdm",
    "AlMf5gaBNFA9JyMTMifIZ6yPpsg8U36aRMPFvb3LH+M3",
]
OWNER = encode("cosmos", b"\x11" * 20)
OPERATOR = encode("cosmos", b"\x22" * 20)
RECIPIENT = encode("cosmos", b"\x33" * 20)
SEND = "/cosmos.bank.v1beta1.MsgSend"
ROTATE = "/cosmos.auth.v1beta1.MsgRotatePubKey"


def key(i):
    return {"@type": "/cosmos.crypto.secp256k1.PubKey", "key": KEYS[i]}


def natural(i):
    digest = hashlib.sha256(base64.b64decode(KEYS[i])).digest()
    return encode("cosmos", hashlib.new("ripemd160", digest).digest())


def changes(module, **row):
    store, k, v = record(module, row, "cosmos")
    return dict(store=store, key=k.hex(), value=v.hex())


def block(height):
    return dict(type="block", chain_id=1, network="hub-demo", height=height,
                time_ms=1_700_000_000_000 + 1000*height, hash=f"{height:02x}"*32,
                authority_modules=["auth", "authz", "feegrant", "withdraw"])


def event(name, **attrs):
    return dict(type=name, attributes=[dict(key=k, value=v) for k, v in attrs.items()])


def fixture():
    account = {"@type": "/cosmos.auth.v1beta1.BaseAccount", "address": OWNER}
    auth = {"@type": "/cosmos.bank.v1beta1.SendAuthorization",
            "spend_limit": [dict(denom="uatom", amount="1000000")], "allow_list": [RECIPIENT]}
    fees = {"@type": "/cosmos.feegrant.v1beta1.AllowedMsgAllowance", "allowed_messages": [SEND],
            "allowance": {"@type": "/cosmos.feegrant.v1beta1.BasicAllowance",
                          "spend_limit": [dict(denom="uatom", amount="20000")]}}
    before = block(99)
    before["changes"] = [
        changes("auth", **account, pub_key=key(0)),
        changes("authz", granter=OWNER, grantee=OPERATOR, authorization=auth),
        changes("feegrant", granter=OWNER, grantee=OPERATOR, allowance=fees),
        changes("withdraw", delegator_address=OWNER, withdraw_address=RECIPIENT),
    ]
    after = block(100)
    after["authority_txs"] = []
    after["executions"] = []

    def add(name, value, *events):
        tx = blob(1, blob(1, wrapped(name, value)))
        index = len(after["authority_txs"])
        after["authority_txs"].append(dict(index=index, data=base64.b64encode(tx).decode()))
        after["executions"].append(dict(hash=hashlib.sha256(tx).hexdigest(), code=0,
                                        events=[event("message", action=name), *events]))

    def rotate(i):
        attrs = dict(address=OWNER, old_pub_key=key(i), new_pub_key=key(i+1),
                     old_pub_key_address=natural(i), new_pub_key_address=natural(i+1))
        add(ROTATE, blob(1, OWNER) + blob(2, pubkey(key(i+1))),
            event("cosmos.auth.v1beta1.EventRotatePubKey", **{k:json.dumps(v) for k,v in attrs.items()}))

    rotate(0)
    send = blob(1, OWNER) + blob(2, RECIPIENT) + blob(3, blob(1, "uatom")+blob(2, "250000"))
    add("/cosmos.authz.v1beta1.MsgExec", blob(1, OPERATOR) + blob(2, wrapped(SEND, send)))
    rotate(1)
    auth["spend_limit"][0]["amount"] = "750000"
    after["changes"] = [changes("auth", **account, pub_key=key(2)),
                        changes("authz", granter=OWNER, grantee=OPERATOR, authorization=auth)]
    return canonical(before) + b"\n" + canonical(after) + b"\n"


if __name__ == "__main__":
    SAMPLE.write_bytes(fixture())
