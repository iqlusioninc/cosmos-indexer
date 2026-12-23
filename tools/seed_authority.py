"""Translate SDK export records into the exact store fields used by the origin.

Unknown protobuf JSON layouts require a raw KV export. Guessing a custom
authorization's target message or silently dropping it could hide a grant.
"""
import base64
import re

from address import decode
from packet import timestamp_ns
from proofs import varint
from storage import require

PATHS = {
    "auth": "auth.accounts",
    "authz": "authz.authorization",
    "feegrant": "feegrant.allowances",
    "withdraw": "distribution.delegator_withdraw_infos",
}
PREFIXES = {
    ("acc", 1): "auth",
    ("authz", 1): "authz",
    ("feegrant", 0): "feegrant",
    ("distribution", 3): "withdraw",
}


def number(tag, value):
    n = int(value)
    require(0 <= n < 2**64, "invalid uint64")
    return varint(tag << 3) + varint(n)


def blob(tag, value):
    if isinstance(value, str):
        value = value.encode()
    return varint(tag << 3 | 2) + varint(len(value)) + value


def prefixed(raw):
    return bytes([len(raw)]) + raw


def wrapped(name, body):
    require(name.startswith("/"), "invalid Cosmos Any type URL")
    return blob(1, name) + blob(2, body)


def strings(tag, values):
    return b"".join(blob(tag, v) for v in values or [])


def coins(tag, values):
    return b"".join(blob(tag, blob(1, c["denom"]) + blob(2, c["amount"])) for c in values or [])


def stamp(tag, text):
    if not text:
        return b""
    if text.endswith("s"):
        match = re.fullmatch(r"([0-9]+)(?:\.([0-9]{1,9}))?s", text)
        require(match, "expected protobuf Duration")
        seconds, nanos = int(match[1]), int((match[2] or "").ljust(9, "0"))
    else:
        seconds, nanos = divmod(timestamp_ns(text), 10**9)
    return blob(tag, number(1, seconds) + number(2, nanos))


def pubkey(value, depth=0):
    require(depth <= 16, "multisig too deep")
    name = value["@type"]
    if name == "/cosmos.crypto.multisig.LegacyAminoPubKey":
        body = number(1, value["threshold"]) + b"".join(
            blob(2, pubkey(v, depth+1)) for v in value["public_keys"])
    else:
        require(set(value) <= {"@type", "key", "value"}, "custom public key needs a KV export")
        if "key" in value:
            body = blob(1, base64.b64decode(value["key"], validate=True))
        else:
            body = base64.b64decode(value["value"], validate=True)
    return wrapped(name, body)


def account(item, hrp):
    name = item["@type"]
    if name == "/cosmos.auth.v1beta1.BaseAccount":
        base = item
    elif "base_account" in item:
        base = item["base_account"]
    elif "base_vesting_account" in item:
        base = item["base_vesting_account"]["base_account"]
    else:
        raise ValueError("custom account needs a KV export")
    address = base["address"]
    body = blob(1, address)
    if base.get("pub_key"):
        body += blob(2, pubkey(base["pub_key"]))
    # Only the common BaseAccount fields affect the authority projection.
    return "acc", b"\x01" + decode(address, hrp), wrapped("/cosmos.auth.v1beta1.BaseAccount", body)


def authorization(a):
    name = a["@type"]
    if name == "/cosmos.authz.v1beta1.GenericAuthorization":
        msg = a["msg"]
        body = blob(1, msg)
    elif name == "/cosmos.bank.v1beta1.SendAuthorization":
        msg = "/cosmos.bank.v1beta1.MsgSend"
        body = coins(1, a["spend_limit"]) + strings(2, a.get("allow_list"))
    elif name == "/cosmos.staking.v1beta1.StakeAuthorization":
        actions = ("Delegate", "Undelegate", "BeginRedelegate", "CancelUnbondingDelegation")
        kinds = ("DELEGATE", "UNDELEGATE", "REDELEGATE", "CANCEL_UNBONDING_DELEGATION")
        kind = a["authorization_type"]
        if isinstance(kind, str) and kind.startswith("AUTHORIZATION_TYPE_"):
            kind = 1 + kinds.index(kind[19:])
        require(1 <= int(kind) <= 4, "unknown staking authorization")
        msg = "/cosmos.staking.v1beta1.Msg" + actions[int(kind)-1]
        body = coins(1, [a["max_tokens"]]) if a.get("max_tokens") else b""
        for tag, key in [(2, "allow_list"), (3, "deny_list")]:
            if a.get(key):
                body += blob(tag, strings(1, a[key]["address"]))
        body += number(4, kind)
    elif name == "/ibc.applications.transfer.v1.TransferAuthorization":
        msg = "/ibc.applications.transfer.v1.MsgTransfer"
        body = b"".join(blob(1, blob(1, row["source_port"]) + blob(2, row["source_channel"])
                             + coins(3, row["spend_limit"]) + strings(4, row.get("allow_list"))
                             + strings(5, row.get("allowed_packet_data"))) for row in a["allocations"])
    else:
        require("value" in a and "msg_type_url" in a, "custom authorization needs a KV export")
        msg = a["msg_type_url"]
        body = base64.b64decode(a["value"], validate=True)
    require(msg.startswith("/"), "invalid target message")
    return msg, wrapped(name, body)


def basic(a):
    return coins(1, a.get("spend_limit")) + stamp(2, a.get("expiration"))


def allowance(a, depth=0):
    require(depth <= 8, "allowance nesting too deep")
    name = a["@type"]
    if name == "/cosmos.feegrant.v1beta1.BasicAllowance":
        body = basic(a)
    elif name == "/cosmos.feegrant.v1beta1.PeriodicAllowance":
        body = blob(1, basic(a["basic"])) + stamp(2, a["period"])
        body += coins(3, a["period_spend_limit"]) + coins(4, a.get("period_can_spend"))
        body += stamp(5, a["period_reset"])
    elif name == "/cosmos.feegrant.v1beta1.AllowedMsgAllowance":
        body = blob(1, allowance(a["allowance"], depth+1)) + strings(2, a["allowed_messages"])
    else:
        require("value" in a, "custom fee allowance needs a KV export")
        body = base64.b64decode(a["value"], validate=True)
    return wrapped(name, body)


def record(module, item, hrp):
    if module == "auth":
        return account(item, hrp)
    if module == "withdraw":
        key = b"\x03" + prefixed(decode(item["delegator_address"], hrp))
        return "distribution", key, decode(item["withdraw_address"], hrp)
    owner = prefixed(decode(item["granter"], hrp))
    spender = prefixed(decode(item["grantee"], hrp))
    if module == "authz":
        msg, any_value = authorization(item["authorization"])
        key = b"\x01" + owner + spender + msg.encode()
        return "authz", key, blob(1, any_value) + stamp(2, item.get("expiration"))
    require(module == "feegrant", "unknown authority module")
    value = blob(1, item["granter"]) + blob(2, item["grantee"]) + blob(3, allowance(item["allowance"]))
    return "feegrant", b"\x00" + spender + owner, value
