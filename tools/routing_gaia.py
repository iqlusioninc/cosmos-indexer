"""Two disposable equal-power Gaia validators with mempool gossip off.

Uses the same pinned binary and loopback-only node settings as the IBC lab.
No production config, credentials, chain, addresses or user-signed files.
"""
import argparse
import base64
from contextlib import ExitStack
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from broker_smoke import eventually, stop
from chain_lab import Chain
from ibc_lab import configure, endpoint, ports, status
import node
from storage import require


KEYS = ("--keyring-backend", "test")


def provision(chain):
    cli = chain.cli
    chain.network = "routing-lab-1"
    chain.profile.update(network=chain.network, adapter="comet")
    chain.env.pop("COSMOS_SDK_ABCI", None)
    chain.env["INDEXER_NETWORK"] = chain.network
    homes = [chain.home, chain.root/"other"]
    ids, owners = [], []
    for number, home in enumerate(homes):
        cli("init", f"validator-{number}", "--chain-id", chain.network, home=home)
        cli("keys", "add", "validator", "--no-backup", *KEYS, home=home)
        owners.append(cli("keys", "show", "validator", "-a", *KEYS, home=home).decode())
        ids.append(cli("comet", "show-node-id", home=home).decode())
    for address in owners:
        cli("genesis", "add-genesis-account", address, chain.amount(1000000))
    # Independent signers make timing measurements independent of nonce queues.
    signers = [f"alice-{i}" for i in range(6)]
    for name in signers:
        cli("keys", "add", name, "--no-backup", *KEYS)
        address = cli("keys", "show", name, "-a", *KEYS).decode()
        cli("genesis", "add-genesis-account", address, chain.amount(100))
    cfg = chain.home/"config"
    second = homes[1]/"config"
    shutil.copyfile(cfg/"genesis.json", second/"genesis.json")
    for home in homes:
        cli("genesis", "gentx", "validator", chain.amount(500000), "--chain-id", chain.network, *KEYS, home=home)
    tx, = (second/"gentx").glob("*.json")
    shutil.copyfile(tx, cfg/"gentx"/tx.name)
    cli("genesis", "collect-gentxs")
    shutil.copyfile(cfg/"genesis.json", second/"genesis.json")
    processes = []
    for i, home in enumerate(homes):
        config = home/"config"
        staged = chain.root/f"stage-{i}"
        node.stage(chain.profile, config, staged, 1000, "comet")
        for name in ("config.toml", "app.toml"):
            shutil.copyfile(staged/name, config/name)
        peer = ids[1-i]+"@127.0.0.1:"+str(ports(1-i)[0]-1)
        configure(config, i, chain.bond, peer)
        comet = config/"config.toml"
        comet.write_text(node.patch(comet.read_text(), {
            ("consensus", "timeout_commit"): "1500ms",
            ("mempool", "broadcast"): False,
        }))
        log = chain.stack.enter_context((chain.root/f"node-{i}.log").open("ab"))
        proc = subprocess.Popen([chain.binary, "start", "--home", home], env=chain.env, cwd=chain.root,
                                stdout=log, stderr=log, start_new_session=True)
        chain.stack.callback(stop, proc)
        processes.append(proc)

    def active():
        nodes = []
        for i, proc in enumerate(processes):
            require(proc.poll() is None, "Gaia routing validator exited")
            port = ports(i)[0]
            info = status(port)
            require(info["node_info"]["network"] == chain.network, "wrong local network")
            if int(info["sync_info"]["latest_block_height"]) < 3 or info["sync_info"]["catching_up"]:
                return None
            require(int(info["validator_info"]["voting_power"]) > 0, "inactive validator")
            nodes.append(dict(address=info["validator_info"]["address"], rpc=endpoint(port)))
        require(nodes[0]["address"] != nodes[1]["address"], "identical consensus addresses")
        return nodes

    nodes = eventually(active, 55)
    signed = []
    for i, name in enumerate(signers):
        raw = chain.root/f"send-{i}.json"
        raw.write_bytes(cli("tx", "bank", "send", name, owners[1], chain.amount(1), "--chain-id",
                            chain.network, "--node", chain.rpc, *KEYS, "--generate-only", "--gas", "350000",
                            "--fees", "500000"+chain.bond, "-o", "json"))
        path = chain.root/f"signed-{i}.json"
        cli("tx", "sign", str(raw), "--from", name, *KEYS, "--chain-id", chain.network, "--node", chain.rpc,
            "--sign-mode", "direct", "--output-document", str(path))
        encoded = cli("tx", "encode", str(path)).decode()
        require(0 < len(base64.b64decode(encoded, validate=True)) < 10000, "invalid lab transaction")
        signed.append(encoded)
    return dict(network=chain.network, nodes=nodes, sentry=endpoint(ports(0)[1]), signed=signed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gaiad", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as path, ExitStack() as stack:
        chain = Chain(Path(path), stack, "gaia", args.gaiad)
        try:
            lab = provision(chain)
            subprocess.run(["node", "extension/tests/routing-lab.mjs", "--gaia"], check=True,
                           input=json.dumps(lab).encode(), timeout=100)
        except Exception:
            # Only count fixed diagnostic strings. Never print keys, raw
            # transactions, daemon output or the contents of test homes.
            for log in chain.root.glob("node-*.log"):
                data = log.read_bytes()
                print(log.name, {s: data.count(s.encode()) for s in
                                 ("ERR", "panic:", "committed state", "address already in use", "Error:")})
            raise


if __name__ == "__main__":
    main()
