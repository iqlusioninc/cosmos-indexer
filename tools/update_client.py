"""Create a separately signable update for an active Tendermint client."""
import argparse
import json
import re
import subprocess

from address import decode
from packet import Endpoint, height_tuple, unsigned
from proofs import b64, un64, canonical
from storage import require


def prepare_update(target, proving, client, height, signer, witness, verifier="cosmos-update"):
    decode(signer, target.config["hrp"])
    require(target.network != proving.network and re.fullmatch("07-tendermint-[0-9]+", client),
            "wrong client or network")
    base = "client/v1/"
    require(target.get(base + "client_status/" + client)["status"] == "Active",
            "cannot update an expired or frozen client")
    state = target.get(base + "client_states/" + client)["client_state"]
    require(state["chain_id"] == proving.network, "incorrect counterparty")
    revision, trusted = height_tuple(state["latest_height"])
    require(0 < trusted < height < 2**63, "choose a target above the client height")
    cs = target.get(base + f"consensus_states/{client}/revision/{revision}/height/{trusted}")["consensus_state"]
    encoded = cs["next_validators_hash"]
    raw = bytes.fromhex(encoded) if re.fullmatch("[a-fA-F0-9]{64}", encoded) else un64(encoded)
    require(len(raw) == 32, "missing validator set hash")
    req = dict(chain=proving.network, primary=proving.config["rpc"], witness=witness, trusted_height=trusted,
               revision_number=revision, target_height=height, timestamp=cs["timestamp"],
               next_validators_hash=b64(raw), numerator=int(state["trust_level"]["numerator"]),
               denominator=int(state["trust_level"]["denominator"]), trusting_period=state["trusting_period"],
               max_clock_drift=state["max_clock_drift"])
    header = json.loads(subprocess.check_output([verifier], input=canonical(req), timeout=70))
    require(header["@type"] == "/ibc.lightclients.tendermint.v1.Header" and
            height_tuple(header["trusted_height"]) == (revision, trusted), "incorrect trust context")
    actual = header["signed_header"]["header"]
    require(actual["chain_id"] == proving.network and int(actual["height"]) == height, "wrong update header")
    msg = {"@type": "/ibc.core.client.v1.MsgUpdateClient", "client_id": client,
           "client_message": header, "signer": signer}
    return dict(network=target.network, chain_id=target.config["id"], message=msg)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("route", type=argparse.FileType())
    parser.add_argument("target", choices=["source", "destination"], help="chain to submit the update on")
    parser.add_argument("client", help="07-tendermint-N on the target chain")
    parser.add_argument("height", type=int, help="finalized header height on the proving chain")
    parser.add_argument("signer")
    parser.add_argument("--witness", required=True, help="independent RPC on the proving chain")
    parser.add_argument("--gas-limit", type=int, required=True)
    parser.add_argument("--fee", required=True)
    args = parser.parse_args()
    route = json.load(args.route)
    other = "source" if args.target == "destination" else "destination"
    plan = prepare_update(Endpoint(route[args.target]), Endpoint(route[other]),
                          args.client, args.height, args.signer, args.witness)
    print(json.dumps(unsigned(plan, args.fee, args.gas_limit), indent=2))
