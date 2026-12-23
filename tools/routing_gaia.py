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

from broker_smoke import eventually, start_cluster, stop
from chain_lab import Chain, SOURCE, STREAM
from ibc_lab import configure, endpoint, ports, status
import node
from storage import canonical, require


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


def exercise(chain, lab):
    # Index only this disposable chain from a recent local height. Empty
    # bootstrap is appropriate for a receipt test, never a portfolio seed.
    root = chain.root
    entry = dict(chain_id=chain.id, denom_id=1, raw_denom=chain.bond, decimals=chain.decimals,
                 symbol=chain.bond.upper(), lifecycle="ACTIVE")
    registry = root/"registry.json"
    registry.write_bytes(canonical(dict(chains=[chain.profile], dictionary=dict(version=1, entries=[entry]))))
    _, start, environment = start_cluster(root, chain.stack)

    def env(role):
        return dict(environment(role), STREAM_BOOTSTRAP="empty", TOKIO_WORKER_THREADS="2")

    subprocess.run([STREAM, "provision"], env=env("admin"), check=True, timeout=30)
    procs = [start([STREAM, role], env(role)) for role in ("aggregate", "forward")]
    procs.append(start([SOURCE, "comet"], dict(chain.env, INDEXER_REGISTRY=str(registry),
                       START_HEIGHT="3", SOURCE_RPC=lab["nodes"][0]["rpc"], SOURCE_GRPC=lab["sentry"],
                       SOURCE_WS="ws://127.0.0.1:26657/websocket", TOKIO_WORKER_THREADS="2")))
    # The wallet starts the test gateways first and stages their public
    # endpoints and ephemeral TLS files. The regular replica owns the edge.
    ready = root/"replica-ready"
    with tempfile.TemporaryFile() as data:
        data.write(json.dumps(lab).encode())
        data.seek(0)
        wallet = subprocess.Popen(["node", "extension/tests/routing-lab.mjs", "--gaia", ready],
                                  stdin=data, start_new_session=True)
    chain.stack.callback(stop, wallet)

    def prepared():
        require(wallet.poll() is None and all(p.poll() is None for p in procs),
                "wallet, source or broker pipeline stopped during startup")
        return ready.is_file()

    eventually(prepared, 20)
    files = json.loads(ready.read_bytes())
    require(set(files) == {"EDGE_PORT", "EDGE_TOKEN_KEY_FILE", "EDGE_SENTRIES", "EDGE_TX_ROUTES"},
            "unexpected replica setting from wallet lab")
    procs.append(start([STREAM, "replica"], dict(env("replica"), **files,
                       EDGE_REQUIRED_CHAINS="1", EDGE_MAX_CHAIN_AGE_MS="20000")))
    require(wallet.wait(timeout=110) == 0, "routing wallet failed")
    require(all(p.poll() is None for p in procs), "indexing pipeline stopped")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gaiad", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as path, ExitStack() as stack:
        chain = Chain(Path(path), stack, "gaia", args.gaiad)
        try:
            exercise(chain, provision(chain))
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
