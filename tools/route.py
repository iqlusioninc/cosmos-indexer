"""Select an ICS-20 route by packet identity. This operation is offline."""
import argparse
import json
from pathlib import Path
import re

from storage import require

CONFIG = Path(__file__).resolve().parents[1] / "config"


def read_config(path=CONFIG):
    registry = json.loads((path / "chains.json").read_bytes())
    pairs = json.loads((path / "routes.json").read_bytes())
    chains = {c["id"]: c for c in registry["chains"]}
    require(len(chains) == len(registry["chains"]), "duplicate chain id")
    routes = {}
    for pair in pairs:
        require(re.fullmatch("[a-f0-9]{40}", pair["sha"]), "expected registry blob hash")
        left, right = pair["chain_1"], pair["chain_2"]
        require(left["id"] != right["id"], "self-channel not supported")
        for local, remote in ((left, right), (right, left)):
            require(re.fullmatch("channel-[0-9]+", local["channel"]) and
                    re.fullmatch("07-tendermint-[0-9]+", local["client"]) and
                    re.fullmatch("connection-[0-9]+", local["connection"]), "invalid channel references")
            key = (local["id"], local["channel"])
            chain = chains[local["id"]]
            require(key not in routes, "ambiguous route")
            require(chain["channels"].get("transfer/" + local["channel"]) == remote["id"],
                    "registry and channel map disagree")
            routes[key] = (local, remote)
    return chains, routes


def select(chains, routes, source_id, channel, endpoints=None):
    route = routes.get((source_id, channel))
    require(route is not None, "unknown source chain or channel, configure a reviewed route")
    config = {}
    for side, ref, offset in zip(("source", "destination"), route, (0, 10000)):
        chain = chains[ref["id"]]
        location = (endpoints or {}).get(chain["network"]) if endpoints is not None else dict(
            rpc=f"http://127.0.0.1:{26657 + offset}",
            rest=f"http://127.0.0.1:{1317 + offset}")
        require(location and set(location) == {"rpc", "rest"}, "expected trusted RPC and REST endpoints")
        config[side] = dict(**ref, network=chain["network"], hrp=chain["hrp"], **location)
    return config


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=CONFIG)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--journey", type=argparse.FileType(), help="references from the Transfers view")
    source.add_argument("--source-id", type=int)
    parser.add_argument("--channel", help="channel on sending chain")
    parser.add_argument("--endpoints", type=argparse.FileType(), help="local JSON map of network to rpc and rest")
    args = parser.parse_args()
    require(bool(args.channel) == (args.source_id is not None), "pass both --source-id and --channel")
    if args.journey:
        # A journey never selects a URL or a signer.
        data = json.load(args.journey)
        args.source_id, args.channel = data["source_id"], data["channel"]
    print(json.dumps(select(*read_config(args.config), args.source_id, args.channel,
                            json.load(args.endpoints) if args.endpoints else None), indent=2))
