"""Run an isolated one-validator chain through the deployed indexer code paths.

Uses only newly generated test accounts, fixed loopback ports and a temporary
home. Never point this lab at a configured node or an existing keyring.
"""
from contextlib import ExitStack
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

from address import decode
from broker_smoke import EDGE, ORIGIN, STREAM, call, eventually, start_cluster, stop
import node
from replica import recover
import seed
from storage import Directory, canonical, publish, require, run


PLUGIN = str(Path("target/debug/cosmos-adr038").resolve())
AUDIT = str(Path("target/debug/cosmos-audit").resolve())
NETWORK = "localhub-1"
RPC = "tcp://127.0.0.1:26657"
PORT = 18080


class Gaia:
    """Disposable chain. The CLI never sees an operator's home directory."""
    def __init__(self, root, stack):
        self.root = root
        self.home = root / "gaia"
        self.spool = root / "spool"
        self.spool.mkdir()
        self.stack = stack
        self.binary = Path(os.environ["GAIAD"]).resolve(strict=True)
        self.env = dict(PATH=os.environ["PATH"], HOME=str(root), COSMOS_SDK_ABCI=PLUGIN,
                        INDEXER_SPOOL=str(self.spool), INDEXER_CHAIN_ID="1",
                        INDEXER_NETWORK=NETWORK, NO_PROXY="127.0.0.1,localhost")
        self.log = root / "node.log"
        self.profile = dict(id=1, network=NETWORK, bond="stake", coin_type=118, hrp="cosmos",
                            enabled=True, adapter="adr038")

    def cli(self, *args):
        proc = subprocess.run([self.binary, *args, "--home", self.home], env=self.env,
                              cwd=self.root, capture_output=True, timeout=60)
        if proc.returncode:
            # Do not print key generation output.
            if args[0] != "keys":
                print(proc.stderr.decode(errors="replace")[-1300:], flush=True)
            raise RuntimeError(f"daemon command {args[0]} exited {proc.returncode}")
        return proc.stdout.strip()

    def init(self):
        self.cli("init", "lab", "--chain-id", NETWORK)
        keys = ["--keyring-backend", "test"]
        for name in ("validator", "recipient"):
            self.cli("keys", "add", name, "--no-backup", *keys)
        addr = self.cli("keys", "show", "validator", "-a", *keys).decode()
        self.validator = self.cli("keys", "show", "validator", "-a", "--bech", "val", *keys).decode()
        self.owner = self.cli("keys", "show", "recipient", "-a", *keys).decode()
        decode(addr, "cosmos")
        decode(self.owner, "cosmos")
        self.cli("genesis", "add-genesis-account", addr, "100000000000stake")
        self.cli("genesis", "gentx", "validator", "100000000stake", "--chain-id", NETWORK, *keys)
        self.cli("genesis", "collect-gentxs")
        package = self.root / "staged"
        config = self.home / "config"
        node.stage(self.profile, config, package, 1000)
        for filename, edits in [
            ("app.toml", {("", "minimum-gas-prices"): "0stake"}),
            ("config.toml", {("consensus", "timeout_commit"): "800ms",
                             ("p2p", "seeds"): "", ("p2p", "persistent_peers"): "",
                             ("p2p", "pex"): False}),
        ]:
            (config / filename).write_text(node.patch((package / filename).read_text(), edits))
        entry = dict(chain_id=1, denom_id=1, raw_denom="stake", decimals=6,
                     symbol="STAKE", lifecycle="ACTIVE")
        self.registry = self.root / "registry.json"
        self.registry.write_bytes(canonical(dict(chains=[self.profile],
                                                 dictionary=dict(version=1, entries=[entry]))))
        subprocess.run([ORIGIN, "check-registry", self.registry], check=True)

    def start(self):
        log = self.stack.enter_context(self.log.open("ab"))
        self.proc = subprocess.Popen([self.binary, "start", "--home", self.home], env=self.env,
                                     cwd=self.root, stdout=log, stderr=log, start_new_session=True)
        self.stack.callback(stop, self.proc)
        def ready():
            require(self.proc.poll() is None, "node stopped during startup")
            status, raw = call(26657, "/status")
            if status != 200:
                return False
            result = json.loads(raw)["result"]
            require(result["node_info"]["network"] == NETWORK, "unexpected network")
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
        info = json.loads(self.cli("tx", *args, "--chain-id", NETWORK, "--node", RPC,
                                   "--from", signer, "--keyring-backend", "test", "--gas", "500000",
                                   "--fees", "500000stake", "--broadcast-mode", "sync", "-o", "json", "-y"))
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
    key = run(EDGE, edge, "key", "118", decode(chain.owner, "cosmos").hex())
    watcher = subprocess.Popen(["node", "extension/tests/chain.mjs", str(root), key])
    stack.callback(watcher.kill)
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
    transfer = chain.submit("validator", "bank", "send", "validator", chain.owner, "42000000stake")
    sent = committed(transfer)
    eventually(lambda: (root/"credited").exists() and watching())
    delegated = committed(chain.submit("recipient", "staking", "delegate", chain.validator, "7000000stake"))
    eventually(lambda: (root/"delegated").exists() and watching())
    unbond = chain.submit("recipient", "staking", "unbond", chain.validator, "2000000stake")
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
    nodes.write_bytes(canonical({"1":"http://127.0.0.1:9090"}))
    subprocess.run([AUDIT], env=dict(env("replica"), AUDIT_ACTIVE_DIR=str(root/"audit"),
                   AUDIT_DAY=str(int(time.time()//86400)), AUDIT_MINIMUM="2", AUDIT_NODES=str(nodes)),
                   timeout=30, check=True)
    status, metrics = call(PORT, "/metrics")
    require(status == 200, "missing metrics")
    print("Gaia export, ADR-038, TLS replication, wallet changes, restore and bank parity passed",
          dict(seed=height, transfer=sent, delegate=delegated, unbond=unbonded), flush=True)
    for line in metrics.decode().splitlines():
        if line.startswith("cosmos_edge_source_to_commit_"):
            print(line)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        chain = Gaia(root, stack)
        try:
            exercise(root, stack, chain)
        except Exception:
            if chain.log.exists():
                print(chain.log.read_text(errors="replace")[-2600:], flush=True)
            raise
