"""Fetch a height-pinned proof, verify it with cosmos-verify, and optionally seal it."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import subprocess
import urllib.parse
import urllib.request

from storage import canonical, require


def b64(raw):
    return base64.b64encode(raw).decode()


def un64(value):
    return base64.b64decode(value, validate=True)


def succeeded(response):
    # CometBFT's JSON encoding can omit the protobuf default (code 0).
    code = response.get("code", 0)
    return type(code) is int and code == 0


def varint(n):
    out = bytearray()
    while n >= 128:
        out.append(128 | (n & 127))
        n >>= 7
    return bytes(out) + bytes([n])


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise ValueError("endpoint redirected")


def request(url, data=None):
    parsed = urllib.parse.urlsplit(url)
    require(parsed.hostname and parsed.username is None and
            (parsed.scheme == "https" or (parsed.scheme == "http" and
             parsed.hostname in ("127.0.0.1", "::1"))), "expected TLS or loopback endpoint")
    req = urllib.request.Request(url, data=canonical(data) if data else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=12) as response:
        value = response.read(4 * 1024 * 1024 + 1)
    require(len(value) <= 4 * 1024 * 1024, "oversized RPC response")
    return json.loads(value)


def check_proof(root, store, key, value, absent, proof, verifier="cosmos-verify"):
    payload = dict(root=b64(root), store=store, key=b64(key), value=b64(value),
                   absent=absent, proof=b64(proof))
    subprocess.run([verifier], input=canonical(payload), check=True, timeout=10)


def fetch(rpc, header, store, key, absent=False, verify=check_proof):
    height = int(header["height"])
    root = bytes.fromhex(header["app_hash"])
    require(store in ("bank", "ibc") and height > 1 and len(root) == 32, "bad proof input")
    # The state produced by H is committed in header H+1.
    params = dict(path=f"/store/{store}/key", data=key.hex().upper(),
                  height=str(height - 1), prove=True)
    result = request(rpc, dict(jsonrpc="2.0", id=1, method="abci_query", params=params))
    data = result["result"]["response"]
    require(succeeded(data) and int(data["height"]) == height - 1, "failed query or wrong query height")
    require(un64(data["key"]) == key, "wrong query key")
    value = un64(data.get("value") or "")
    require(absent == (not value), "unexpected membership")
    ops = (data.get("proofOps") or data.get("proof_ops"))["ops"]
    require(len(ops) == 2, "expected two proof layers")
    proof = bytearray()
    for op, kind, expected in zip(ops, ["ics23:iavl", "ics23:simple"], [key, store.encode()]):
        require(op["type"] == kind and un64(op["key"]) == expected, "wrong proof path")
        encoded = un64(op["data"])
        proof.extend(b"\x0a" + varint(len(encoded)) + encoded)
    verify(root, store, key, value, absent, bytes(proof))
    return dict(proof=b64(proof), value=b64(value), absent=absent)


def object_id(header, store, key):
    return hashlib.sha256(canonical(["edge/proof/v1", header["network"],
                                     str(header["height"]), store, key.hex()])).hexdigest()


def seal_balance(rpc, header, raw, denom, root, absent=False):
    require(len(raw) in (20, 32) and 1 <= len(denom) <= 256, "invalid address or denom")
    key = bytes([2, len(raw)]) + raw + denom.encode("ascii")
    result = fetch(rpc, header, "bank", key, absent)
    file = root / "proofs" / (object_id(header, "bank", key) + ".json")
    file.parent.mkdir(parents=True, exist_ok=True)
    with file.open("xb") as output:
        output.write(canonical(result))
    return file


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("header", type=argparse.FileType())
    parser.add_argument("denom")
    parser.add_argument("--rpc", required=True)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--absent", action="store_true")
    args = parser.parse_args()
    header = json.load(args.header)
    raw = bytes.fromhex(os.environ["PROOF_ADDRESS_HEX"])
    file = seal_balance(args.rpc, header, raw, args.denom, args.root, args.absent)
    print(file.name)


if __name__ == "__main__":
    main()
