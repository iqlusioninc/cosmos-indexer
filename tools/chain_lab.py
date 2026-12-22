"""Run an isolated one-validator chain through the deployed indexer code paths.

Uses only newly generated test accounts, fixed loopback ports and a temporary
home. Never point this lab at a configured node or an existing keyring.
"""
import argparse
from contextlib import ExitStack
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile

from address import decode
from broker_smoke import EDGE, ORIGIN, STREAM, call, eventually, start_cluster, stop
import node
from replica import recover
import seed
from storage import Directory, canonical, publish, require, run


PLUGIN = str(Path("target/debug/cosmos-adr038").resolve())
AUDIT = str(Path("target/debug/cosmos-audit").resolve())
RPC = "tcp://127.0.0.1:26657"
PORT = 18080
PROFILES = {
    # The IDs match the catalog. These chain IDs and assets are local only.
    "gaia": (1, "localhub-1", "cosmos", "stake", 6, 500000),
    "osmosis": (2, "localosmosis", "osmo", "uosmo", 6, 500000),
    "dydx": (3, "localdydxprotocol", "dydx", "adv4tnt", 18, 10**17),
}


class Chain:
    """Disposable chain. The CLI never sees an operator's home directory."""
    def __init__(self, root, stack, name, binary):
        self.root = root
        self.home = root / name
        self.name = name
        self.id, self.network, self.hrp, self.bond, self.decimals, self.fee = PROFILES[name]
        self.spool = root / "spool"
        self.spool.mkdir()
        self.stack = stack
        self.binary = binary.resolve(strict=True)
        self.env = dict(PATH=os.environ["PATH"], HOME=str(root), COSMOS_SDK_ABCI=PLUGIN,
                        INDEXER_SPOOL=str(self.spool), INDEXER_CHAIN_ID=str(self.id),
                        INDEXER_NETWORK=self.network, NO_PROXY="127.0.0.1,localhost")
        self.log = root / "node.log"
        self.profile = dict(id=self.id, network=self.network, bond=self.bond, coin_type=118, hrp=self.hrp,
                            enabled=True, adapter="adr038")
        self.start_flags = []
        if name == "dydx":
            self.profile.update(adapter="dydx", assets={"0":"dydx:asset/0"})
            self.start_flags = ["--price-daemon-enabled=false", "--bridge-daemon-enabled=false",
                                "--liquidation-daemon-enabled=false", "--max-daemon-unhealthy-seconds",
                                "4294967295"]
        if name == "osmosis":
            self.start_flags = ["--reject-config-defaults"]

    def amount(self, coins):
        return str(coins*10**self.decimals)+self.bond

    def cli(self, *args):
        proc = subprocess.run([self.binary, *args, "--home", self.home], env=self.env,
                              cwd=self.root, capture_output=True, timeout=60)
        if proc.returncode:
            # Do not print key generation output.
            if args[0] != "keys":
                print(proc.stderr.decode(errors="replace")[-1300:], flush=True)
            raise RuntimeError(f"daemon command {args[0]} exited {proc.returncode}")
        return proc.stdout.strip()

    def genesis(self, config):
        if self.name == "dydx":
            # Use the same exchange, rewards and oracle setup as this exact
            # upstream release's single-validator IBC test network.
            upstream = Path(os.environ["DYDX_ROOT"]).resolve(strict=True)
            subprocess.run(["bash", "-ec", '''
                source ./genesis.sh
                edit_genesis "$1" "$2" "" "" "" "$3/daemons/pricefeed/client/constants/testdata" \
                    "$3/testing/delaymsg_config" "" ""
            ''', "lab", config, self.owner, upstream], env=self.env, check=True,
                           cwd=upstream/"testing", stdout=subprocess.DEVNULL, timeout=360)
        path = config / "genesis.json"
        genesis = json.loads(path.read_bytes())
        app = genesis["app_state"]
        if self.name == "osmosis":
            app["staking"]["params"]["bond_denom"] = self.bond
            app["mint"]["params"]["mint_denom"] = self.bond
            app["txfees"]["basedenom"] = self.bond
            path.write_bytes(canonical(genesis))
        require(app["staking"]["params"]["bond_denom"] == self.bond, "incorrect test bond denom")

    def init(self):
        self.cli("init", "lab", "--chain-id", self.network)
        keys = ["--keyring-backend", "test"]
        for name in ("validator", "recipient"):
            self.cli("keys", "add", name, "--no-backup", *keys)
        addr = self.cli("keys", "show", "validator", "-a", *keys).decode()
        self.validator = self.cli("keys", "show", "validator", "-a", "--bech", "val", *keys).decode()
        self.owner = self.cli("keys", "show", "recipient", "-a", *keys).decode()
        decode(addr, self.hrp)
        decode(self.owner, self.hrp)
        config = self.home / "config"
        self.genesis(config)
        prefix = ["genesis"] if self.name == "gaia" else []
        self.cli(*prefix, "add-genesis-account", addr, self.amount(1000000))
        self.cli(*prefix, "gentx", "validator", self.amount(500000), "--chain-id", self.network, *keys)
        self.cli(*prefix, "collect-gentxs")
        package = self.root / "staged"
        node.stage(self.profile, config, package, 1000)
        app_settings = {("", "minimum-gas-prices"): "0"+self.bond}
        if self.name == "dydx":
            app_settings[("oracle", "enabled")] = False
        for filename, edits in [
            ("app.toml", app_settings),
            ("config.toml", {("consensus", "timeout_commit"): "800ms",
                             ("p2p", "seeds"): "", ("p2p", "persistent_peers"): "",
                             ("p2p", "pex"): False}),
        ]:
            (config / filename).write_text(node.patch((package / filename).read_text(), edits))
        entry = dict(chain_id=self.id, denom_id=1, raw_denom=self.bond, decimals=self.decimals,
                     symbol=self.bond.upper(), lifecycle="ACTIVE")
        entries = [entry]
        if self.name == "dydx":
            entries.append(dict(chain_id=3, denom_id=2, raw_denom="dydx:asset/0",
                                decimals=6, symbol="QUOTE", lifecycle="ACTIVE"))
        self.registry = self.root / "registry.json"
        self.registry.write_bytes(canonical(dict(chains=[self.profile],
                                                 dictionary=dict(version=1, entries=entries))))
        subprocess.run([ORIGIN, "check-registry", self.registry], check=True)

    def start(self):
        log = self.stack.enter_context(self.log.open("ab"))
        self.proc = subprocess.Popen([self.binary, "start", "--home", self.home, *self.start_flags], env=self.env,
                                     cwd=self.root, stdout=log, stderr=log, start_new_session=True)
        self.stack.callback(stop, self.proc)
        def ready():
            require(self.proc.poll() is None, "node stopped during startup")
            status, raw = call(26657, "/status")
            if status != 200:
                return False
            result = json.loads(raw)["result"]
            require(result["node_info"]["network"] == self.network, "unexpected network")
            return int(result["sync_info"]["latest_block_height"]) >= 4
        eventually(ready, 45)

    def export(self):
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait(timeout=20)
        blocks = sorted(self.spool.glob("*.json"))
        require(len(blocks) >= 4, "missing ADR-038 callbacks")
        records = [json.loads(f.read_bytes()) for f in blocks]
        require([x["height"] for x in records] == list(range(1, len(blocks)+1)), "gap in node callbacks")
        tip = {k: records[-1][k] for k in ("network", "chain_id", "height", "time_ms", "hash")}
        export = self.root / "state.json"
        self.cli("export", "--height", str(tip["height"]), "--output-document", str(export))
        data = io.BytesIO()
        seed.convert(self.profile, tip, export, "sdk", data)
        subprocess.run([ORIGIN, "seed", self.registry, self.root/"writer", self.root/"archive"],
                       input=data.getvalue(), check=True)
        for file in blocks:
            file.unlink()
        print("SDK export seeded at height", tip["height"], flush=True)
        return tip["height"]

    def submit(self, signer, *args):
        info = json.loads(self.cli("tx", *args, "--chain-id", self.network, "--node", RPC,
                                   "--from", signer, "--keyring-backend", "test", "--gas", "500000",
                                   "--fees", str(self.fee)+self.bond, "--broadcast-mode", "sync", "-o", "json", "-y"))
        require(int(info["code"]) == 0, "transaction rejected by local node " + str(info.get("raw_log")))
        return info["txhash"].lower()


def exercise(root, stack, chain):
    chain.init()
    chain.start()
    height = chain.export()
    _, start, env = start_cluster(root, stack)
    store = Directory(root / "objects")
    publish(store, EDGE, root/"writer", "lab", root/"checkpoint.key")
    subprocess.run([STREAM, "provision"], env=env("admin"), check=True, timeout=30)
    edge = root / "reader"
    def restore_reader():
        raw = subprocess.check_output([STREAM, "bounds"], env=env("replica"), timeout=10)
        recover(store, EDGE, edge, "lab", root/"checkpoint.pem", *map(int, raw.split()))
        return start([STREAM, "replica"], env("replica"))
    reader = restore_reader()
    aggregate = start([STREAM, "aggregate"], dict(env("aggregate"), AUDIT_ACTIVE_DIR=str(root/"audit")))
    forward = start([STREAM, "forward"], env("forward"))
    chain.start()

    def ready():
        require(all(p.poll() is None for p in (aggregate, forward, reader, chain.proc)), "pipeline stopped")
        return call(PORT)[0] == 200 and json.loads(run(EDGE, edge, "inspect"))["seq"] > 1
    eventually(ready)
    key = run(EDGE, edge, "key", "118", decode(chain.owner, chain.hrp).hex())
    watcher = subprocess.Popen(["node", "extension/tests/chain.mjs", str(root), key, str(chain.fee)],
                               start_new_session=True)
    stack.callback(stop, watcher)
    def watching():
        require(watcher.poll() is None, "wallet SDK failed")
        return (root/"watching").exists()
    eventually(watching)
    def committed(tx):
        def find():
            if not ready():
                return False
            query = dict(addr_keys=[list(bytes.fromhex(key))], include_history=True)
            p = json.loads(subprocess.check_output([EDGE, "query"], input=canonical(query), env=env("replica")))
            for history in p["history"]:
                for entry in history["entries"]:
                    if bytes(entry["tx_hash"]).hex() == tx:
                        require(entry["code"] == 0, "failed transaction committed")
                        return entry["height"]
            return False
        return eventually(find)
    transfer = chain.submit("validator", "bank", "send", "validator", chain.owner, chain.amount(42))
    sent = committed(transfer)
    eventually(lambda: (root/"credited").exists() and watching())
    delegated = committed(chain.submit("recipient", "staking", "delegate", chain.validator, chain.amount(7)))
    eventually(lambda: (root/"delegated").exists() and watching())
    unbond = chain.submit("recipient", "staking", "unbond", chain.validator, chain.amount(2))
    unbonded = committed(unbond)
    require(watcher.wait(timeout=25) == 0, "wallet watcher failed")
    require(height < sent < delegated < unbonded, "out of order commits")

    # Recover from the pre-transfer snapshot while the validator continues.
    stop(reader)
    edge.rename(root/"retired")
    reader = restore_reader()
    require(committed(transfer) == sent, "transfer recovery failed")
    require(committed(unbond) == unbonded, "incomplete replay")
    nodes = root / "nodes.json"
    nodes.write_bytes(canonical({str(chain.id):"http://127.0.0.1:9090"}))
    # Wait for the sampler's next durable batch and require the recipient.
    def sampled():
        for file in (root/"audit").glob(f"chain-{chain.id}-*.json"):
            record = json.loads(file.read_bytes())
            if chain.owner in record["owners"]:
                return record["day"]
        require(aggregate.poll() is None, "origin stopped before sampling")
        return False
    day = eventually(sampled, 120)
    subprocess.run([AUDIT], env=dict(env("replica"), AUDIT_ACTIVE_DIR=str(root/"audit"),
                   AUDIT_DAY=str(day), AUDIT_MINIMUM="2", AUDIT_NODES=str(nodes)),
                   timeout=30, check=True)
    status, metrics = call(PORT, "/metrics")
    require(status == 200, "missing metrics")
    print(chain.name, "export, ADR-038, TLS replication, wallet changes, restore and bank parity passed",
          dict(seed=height, transfer=sent, delegate=delegated, unbond=unbonded), flush=True)
    for line in metrics.decode().splitlines():
        if line.startswith("cosmos_edge_source_to_commit_"):
            print(line)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chain", choices=PROFILES)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        chain = Chain(root, stack, args.chain, args.binary)
        try:
            exercise(root, stack, chain)
        except Exception:
            if chain.log.exists():
                print(chain.log.read_text(errors="replace")[-2600:], flush=True)
            raise
