"""Stage SDK streaming and CometBFT settings for a dedicated, non-signing index node."""
import argparse
import json
from pathlib import Path
import re
import tomllib

from storage import require


def patch(text, updates):
    parsed = tomllib.loads(text)
    current = ""
    lines = []
    pending = dict(updates)
    for line in text.splitlines(keepends=True):
        section = re.match(r"^\s*\[([-a-zA-Z0-9_.]+)\]\s*(?:#.*)?$", line)
        if section:
            current = section[1]
        prop = re.match(r"^\s*([-a-zA-Z0-9_]+)\s*=", line)
        key = (current, prop[1]) if prop else None
        if key in pending:
            # Limit rewriting to single-line keys in generated node configs.
            require(prop[1] in tomllib.loads(line), "expected a single-line node setting")
            line = f"{prop[1]} = {json.dumps(pending.pop(key))}\n"
        lines.append(line)
    result = "".join(lines)
    require(not pending, f"expected node settings missing: {sorted(pending)}")
    verified = tomllib.loads(result)
    for (section, prop), value in updates.items():
        parent = parsed
        for name in filter(None, section.split(".")):
            parent = parent[name]
        parent[prop] = value
    require(verified == parsed, "unexpected node configuration change")
    return result


def stage(profile, config, output, retention, capture=None):
    require(profile.get("enabled") is True, "enable a reviewed chain profile first")
    require(1 <= profile["id"] <= 65535 and re.fullmatch(r"[A-Za-z0-9._-]+",profile["network"]),
            "invalid chain identity")
    require(100 <= retention <= 10000000, "review the pruning window")
    genesis = json.loads((config / "genesis.json").read_bytes())
    require(genesis["chain_id"] == profile["network"], "wrong genesis")
    app_text = (config/"app.toml").read_text()
    app = tomllib.loads(app_text)
    if capture is None:
        capture = "comet" if profile["adapter"] == "comet" else "adr038"
    streaming = capture == "adr038"
    require((streaming and profile["adapter"] in ("adr038", "injective", "dydx")) or
            (capture == "comet" and profile["adapter"] in ("comet", "injective")),
            "unsupported capture method for chain adapter")
    if profile["adapter"] == "injective":
        require(profile["coin_type"] == 60 and bytes.fromhex(profile["deposit_prefix"]),
                "verify exchange deposit prefix")
    settings = {
        ("", "pruning"): "custom", ("", "pruning-keep-recent"): str(retention),
        ("", "pruning-interval"): "10", ("grpc", "enable"): True,
        ("grpc", "address"): "127.0.0.1:9090",
    }
    for section, values in {
        "api": {"enable":True,"address":"tcp://127.0.0.1:1317"},
        "grpc-web":{"enable":False},
        "chainstream":{"address":"127.0.0.1:9999", "enable":False},
        "stream":{"address":"127.0.0.1:9999", "enable":False},
        "json-rpc":{"address":"127.0.0.1:8545","ws-address":"127.0.0.1:8546"},
    }.items():
        for key, value in values.items():
            if key in app.get(section,{}):
                settings[section, key] = value
    keys = ["bank", "staking", "distribution", "ibc", "wasm"]
    modules = profile.get("authority", [])
    if modules and profile["adapter"] == "injective":
        require(bool(profile.get("comet_authority")) == (not streaming),
                "mark event-directed Injective authority as partial with comet_authority")
    require(isinstance(modules, list) and modules == sorted(set(modules))
            and set(modules) <= {"auth", "authz", "feegrant", "withdraw"}, "invalid authority capture")
    keys += [("acc" if m == "auth" else m) for m in modules if m != "withdraw"]
    keys += {"injective":["exchange","evm"],"dydx":["subaccounts"]}.get(profile["adapter"],[])
    if streaming or "abci" in app.get("streaming", {}):
        settings.update({("streaming.abci","plugin"):"abci" if streaming else "",
                         ("streaming.abci","keys"):keys if streaming else [],
                         ("streaming.abci","stop-node-on-err"):True})
    app_out = patch(app_text,settings)
    comet_text = (config/"config.toml").read_text()
    comet = tomllib.loads(comet_text)
    require(not comet.get("priv_validator_laddr"), "remote validator signer configured")
    comet_settings = {
        ("rpc","laddr"):"tcp://127.0.0.1:26657", ("tx_index","indexer"):"null",
        ("rpc","unsafe"):False, ("p2p","laddr"):"tcp://127.0.0.1:26656",
    }
    for section, prop, value in [
        ("rpc", "pprof_laddr", ""),
        ("rpc", "grpc_laddr", ""),
        ("instrumentation", "prometheus_listen_addr", "127.0.0.1:26660"),
        ("p2p", "external_address", ""),
    ]:
        if prop in comet.get(section,{}):
            comet_settings[section, prop] = value
    comet_out = patch(comet_text, comet_settings)
    env = [f"INDEXER_CHAIN_ID={profile['id']}", f"INDEXER_NETWORK={profile['network']}",
           "INDEXER_SPOOL=/var/lib/cosmos-indexer/spool"]
    if streaming:
        env.append("COSMOS_SDK_ABCI=/opt/cosmos-indexer/cosmos-adr038")
        if modules:
            env.append("INDEXER_AUTHORITY=" + ",".join(modules))
        if profile["adapter"] == "injective":
            env.append("INDEXER_EVM_RESULTS=1")
    output.mkdir(mode=0o700,parents=True,exist_ok=False)
    (output/"app.toml").write_text(app_out)
    (output/"config.toml").write_text(comet_out)
    (output/"node.env").write_text("\n".join(env)+"\n")


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registry",type=argparse.FileType())
    parser.add_argument("chain_id",type=int)
    parser.add_argument("config",type=Path,help="dedicated node config directory")
    parser.add_argument("output",type=Path,help="new staging directory")
    parser.add_argument("--keep-recent",type=int,default=10000)
    parser.add_argument("--capture",choices=["adr038","comet"])
    args=parser.parse_args()
    matches=[c for c in json.load(args.registry)["chains"] if c["id"]==args.chain_id]
    require(len(matches)==1,"expected a unique chain ID")
    stage(matches[0],args.config,args.output,args.keep_recent,args.capture)
