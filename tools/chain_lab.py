"""Run an isolated one-validator chain through the deployed indexer code paths.

Uses only newly generated test accounts, fixed loopback ports and a temporary
home. Never point this lab at a configured node or an existing keyring.
"""
import argparse
import base64
from contextlib import ExitStack
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time

from address import decode, encode
from broker_smoke import EDGE, ORIGIN, STREAM, binary, call, eventually, start_cluster, stop
import node
from packet import timestamp_ns
from replica import recover
import seed
from storage import Directory, canonical, publish, require, run


PLUGIN = binary("adr038")
AUDIT = binary("audit")
SOURCE = binary("source")
PORT = 18080
PROFILES = {
    # The IDs match the catalog. These chain IDs and assets are local only.
    "gaia": (1, "localhub-1", "cosmos", "stake", 6, 500000),
    "osmosis": (2, "localosmosis", "osmo", "uosmo", 6, 500000),
    "dydx": (3, "localdydxprotocol", "dydx", "adv4tnt", 18, 10**17),
    "injective": (4, "injective-777", "inj", "inj", 18, 10**17),
}


class Chain:
    """Disposable chain. The CLI never sees an operator's home directory."""
    def __init__(self, root, stack, name, binary, evm_lab=None):
        self.root = root
        self.home = root / name
        self.name = name
        self.rpc_port = 26657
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
        self.downtime = False
        self.capture = "adr038"
        self.evm_lab = evm_lab
        self.fixture = None
        require(not evm_lab or name == "injective", "the EVM lab requires Injective")
        if name == "dydx":
            self.profile.update(adapter="dydx", assets={"0":"dydx:asset/0"})
            self.start_flags = ["--price-daemon-enabled=false", "--bridge-daemon-enabled=false",
                                "--liquidation-daemon-enabled=false", "--max-daemon-unhealthy-seconds",
                                "4294967295"]
        if name == "osmosis":
            self.start_flags = ["--reject-config-defaults"]
        if name == "injective":
            self.profile.update(adapter="injective", deposit_prefix="01", coin_type=60)
            self.capture = "comet"
            del self.env["COSMOS_SDK_ABCI"]
            self.env["LD_LIBRARY_PATH"] = str(self.binary.parent)
            if evm_lab:
                self.start_flags = ["--json-rpc.enable=true", "--json-rpc.api=eth",
                                    "--json-rpc.address=127.0.0.1:8545", "--json-rpc.ws-address=127.0.0.1:8546"]

    def amount(self, coins):
        return str(coins*10**self.decimals)+self.bond

    @property
    def rpc(self):
        return f"tcp://127.0.0.1:{self.rpc_port}"

    def cli(self, *args, home=None):
        proc = subprocess.run([self.binary, *args, "--home", home or self.home], env=self.env,
                              cwd=self.root, capture_output=True, timeout=60)
        if proc.returncode:
            # Do not print key generation output.
            if args[0] != "keys":
                error = proc.stderr.decode(errors="replace")
                print(error if len(error) <= 2000 else error[:1100]+" ... "+error[-800:], flush=True)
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
        if self.name=="gaia" and self.downtime:
            # Only the disposable lab genesis is edited. The smaller
            # validator is never started and cannot prevent finality.
            app["slashing"]["params"].update(signed_blocks_window="30",
                min_signed_per_window="0.500000000000000000",
                slash_fraction_downtime="0.010000000000000000")
            path.write_bytes(canonical(genesis))
        if self.name in ("osmosis", "injective"):
            app["staking"]["params"]["bond_denom"] = self.bond
            app["mint"]["params"]["mint_denom"] = self.bond
            if self.name == "osmosis":
                app["txfees"]["basedenom"] = self.bond
            else:
                # Use Injective setup.sh's local network limit. Its default
                # lane rejects transactions above half of the block limit.
                genesis["consensus"]["params"]["block"]["max_gas"] = "150000000"
                if self.evm_lab:
                    evm = app["evm"]["params"]["chain_config"]
                    field = "eip155_chain_id" if "eip155_chain_id" in evm else "eip155ChainID"
                    require(field in evm, "missing EVM network identifier")
                    evm[field] = "31337"
                for field in ("min_deposit", "expedited_min_deposit"):
                    app["gov"]["params"][field][0]["denom"] = self.bond
            path.write_bytes(canonical(genesis))
        require(app["staking"]["params"]["bond_denom"] == self.bond, "incorrect test bond denom")

    def init(self):
        self.cli("init", "lab", "--chain-id", self.network)
        keys = ["--keyring-backend", "test"]
        for name in ("validator", "recipient"):
            self.cli("keys", "add", name, "--no-backup", *keys)
        addr = self.cli("keys", "show", "validator", "-a", *keys).decode()
        self.sender = addr
        self.validator = self.cli("keys", "show", "validator", "-a", "--bech", "val", *keys).decode()
        self.owner = self.cli("keys", "show", "recipient", "-a", *keys).decode()
        decode(addr, self.hrp)
        decode(self.owner, self.hrp)
        config = self.home / "config"
        self.genesis(config)
        prefix = ["genesis"] if self.name in ("gaia", "injective") else []
        extra = ["--chain-id", self.network] if self.name == "injective" else []
        self.cli(*prefix, "add-genesis-account", addr, self.amount(1000000), *extra)
        if self.downtime:
            require(self.name=="gaia","downtime exercise requires disposable Gaia genesis")
            other = self.root/"absent"
            self.cli("init","absent","--chain-id",self.network,home=other)
            self.cli("keys","add","absent","--no-backup",*keys,home=other)
            self.absent = self.cli("keys","show","absent","-a",*keys,home=other).decode()
            self.absent_val = self.cli("keys","show","absent","-a","--bech","val",*keys,home=other).decode()
            self.cli("genesis","add-genesis-account",self.absent,self.amount(2000))
            shutil.copyfile(config/"genesis.json",other/"config/genesis.json")
            self.cli("genesis","gentx","absent",self.amount(1000),"--chain-id",self.network,*keys,home=other)
            config.joinpath("gentx").mkdir(exist_ok=True)
            tx, = (other/"config/gentx").glob("*.json")
            shutil.copyfile(tx,config/"gentx"/tx.name)
        if self.evm_lab:
            self.fixture = json.loads(subprocess.check_output([
                "node", "extension/tests/evm-lab.mjs", self.evm_lab, "0x"+decode(self.owner,self.hrp).hex()
            ], timeout=15))
            signer = encode(self.hrp, bytes.fromhex(self.fixture["signer"][2:]))
            self.cli(*prefix, "add-genesis-account", signer, self.amount(10), *extra)
            contract = self.fixture["contract"]
            self.profile["contracts"] = {contract: "erc20:"+contract}
        self.cli(*prefix, "gentx", "validator", self.amount(500000), "--chain-id", self.network, *keys)
        self.cli(*prefix, "collect-gentxs")
        package = self.root / "staged"
        node.stage(self.profile, config, package, 1000, self.capture)
        app_settings = {("", "minimum-gas-prices"): "0"+self.bond}
        if self.name == "injective":
            app_settings[("", "minimum-gas-prices")] = "1inj"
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
        if self.fixture:
            entries.append(dict(chain_id=self.id, denom_id=2, raw_denom="erc20:"+self.fixture["contract"],
                                decimals=0, symbol="LAB", lifecycle="ACTIVE"))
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
            status, raw = call(self.rpc_port, "/status")
            if status != 200:
                return False
            result = json.loads(raw)["result"]
            require(result["node_info"]["network"] == self.network, "unexpected network")
            return int(result["sync_info"]["latest_block_height"]) >= 4
        eventually(ready, 45)

    def committed_height(self):
        # Comet may expose H through /status while the app is still at H-1.
        # Pin the *committed* version only after the plugin has synced its file.
        status, raw = call(self.rpc_port, "/abci_info")
        require(status == 200, "could not read the application's commitment")
        app = json.loads(raw)["result"]["response"]
        height = int(app["last_block_height"])
        if height < 4 or not (self.spool / f"{height:020d}.json").is_file():
            return None
        if (self.spool / f"{height+1:020d}.json").exists():
            return None
        digest = app["last_block_app_hash"]
        if len(digest) != 64:
            digest = base64.b64decode(digest,validate=True).hex()
        require(len(bytes.fromhex(digest)) == 32, "invalid application hash")
        return height, digest

    def seed_data(self):
        if self.name == "dydx":
            height, digest = eventually(self.committed_height)
        if self.capture == "comet":
            status, raw = call(self.rpc_port, "/status")
            require(status == 200, "could not get committed tip")
            info = json.loads(raw)["result"]["sync_info"]
            tip = dict(network=self.network, chain_id=self.id, height=int(info["latest_block_height"]),
                       hash=info["latest_block_hash"].lower(),
                       time_ms=timestamp_ns(info["latest_block_time"])//10**6)
        self.proc.send_signal(signal.SIGTERM)
        self.proc.wait(timeout=20)
        blocks = sorted(self.spool.glob("*.json"))
        if self.capture == "adr038":
            require(len(blocks) >= 4, "missing ADR-038 callbacks")
            records = [json.loads(f.read_bytes()) for f in blocks]
            require([x["height"] for x in records] == list(range(1, len(blocks)+1)), "gap in node callbacks")
            tip = {k: records[-1][k] for k in ("network", "chain_id", "height", "time_ms", "hash")}
        else:
            require(not blocks, "unexpected second capture source")
        export = self.root / "state.json"
        if self.name == "dydx":
            require(height == tip["height"], f"stopped at {tip['height']} after reading commitment {height}")
            # Upstream explicitly disables genesis export. The separate CLI
            # checks the stopped DB against the preceding ABCI commitment.
            self.cli("indexer-dump", str(tip["height"]), digest, str(export))
            fmt = "kv"
        else:
            self.cli("export", "--height", str(tip["height"]), "--output-document", str(export))
            fmt = "sdk"
        data = io.BytesIO()
        contracts = None
        if self.fixture:
            # The creation transaction is submitted only after the seed.
            contracts = self.root/"empty-contracts.jsonl"
            contracts.touch(exist_ok=False)
        seed.convert(self.profile, tip, export, fmt, data, contracts=contracts)
        for file in blocks:
            file.unlink()
        print(self.network, fmt, "export at height", tip["height"], flush=True)
        return tip["height"], data.getvalue()

    def export(self):
        height, data = self.seed_data()
        subprocess.run([ORIGIN, "seed", self.registry, self.root/"writer", self.root/"archive"],
                       input=data, check=True)
        return height

    def submit(self, signer, *args, gas=500000):
        fee = (self.fee*gas+499999)//500000
        info = json.loads(self.cli("tx", *args, "--chain-id", self.network, "--node", self.rpc,
                                   "--from", signer, "--keyring-backend", "test", "--gas", str(gas),
                                   "--fees", str(fee)+self.bond, "--broadcast-mode", "sync", "-o", "json", "-y"))
        require(int(info["code"]) == 0, "transaction rejected by local node " + str(info.get("raw_log")))
        return info["txhash"].lower()

    def create_token(self):
        info = json.loads(self.cli("tx", "evm", "raw", self.fixture["raw"], "--node", self.rpc,
                                   "--chain-id", self.network, "--broadcast-mode", "sync", "-o", "json", "-y"))
        require(int(info["code"]) == 0, "EVM deployment rejected by local node "+str(info.get("raw_log")))
        return info["txhash"].lower()


def histogram(port=PORT):
    status, metrics = call(port, "/metrics")
    require(status == 200, "missing metrics")
    prefix = "cosmos_edge_source_to_commit_seconds_"
    out = {}
    for line in metrics.decode().splitlines():
        if line.startswith(prefix):
            name, value = line.removeprefix(prefix).split()
            out[name] = float(value) if name == "sum" else int(value)
    require("count" in out and 'bucket{le="0.2"}' in out, "missing source timing")
    return out


def fanout(chain, confirmed):
    # More than 10,000 distinct recipients so the real sampler must evict.
    hashes = []
    for batch in range(105):
        start = batch*100
        outputs = [encode(chain.hrp, hashlib.sha256(f"lab-{i}".encode()).digest()[:20])
                   for i in range(start,start+100)]
        tx = chain.submit("validator","bank","multi-send","validator",*outputs,
                          chain.amount(1),gas=9000000)
        height = confirmed(tx, outputs[0])
        hashes.append(tx)
        if batch%10 == 0 or batch == 104:
            print("Confirmed multisend recipients", start+100, "at height", height, flush=True)
    return hashes


def exercise_permissions(chain, committed, address_key, replica_env):
    """Run only on the newly generated loopback Gaia network after bank checks."""
    require(chain.name == "gaia" and chain.network == "localhub-1" and
            chain.rpc == "tcp://127.0.0.1:26657", "expected the disposable Gaia lab")
    def read(who):
        request = dict(addr_keys=[list(bytes.fromhex(address_key(who)))], include_authority=True)
        result = json.loads(subprocess.check_output([EDGE, "query"], input=canonical(request),
                                                    env=replica_env, timeout=10))
        return result["authority"][0]
    scope = read(chain.owner)
    require(scope["chains"][0]["seeded"] and scope["chains"][0]["partial"] == (chain.capture=="comet"),
            "incorrect permission coverage")
    require(len(scope["keys"]) == 1 and scope["keys"][0]["address"] == chain.owner
            and scope["keys"][0]["natural_address"] == chain.owner, "missing first signing key")
    msg = "/cosmos.bank.v1beta1.MsgSend"
    grant = chain.submit("recipient","authz","grant",chain.sender,"send","--spend-limit",chain.amount(2))
    committed(grant)
    committed(chain.submit("recipient","feegrant","grant","recipient",chain.sender,
                           "--spend-limit",chain.amount(2),"--allowed-messages",msg))
    committed(chain.submit("recipient","distribution","set-withdraw-addr",chain.sender))
    signed_by_grantee = chain.root/"authz-send.json"
    signed_by_grantee.write_bytes(chain.cli("tx","bank","send",chain.owner,chain.sender,chain.amount(1),
        "--chain-id",chain.network,"--node",chain.rpc,"--keyring-backend","test","--generate-only","-o","json"))
    executed = chain.submit("validator","authz","exec",str(signed_by_grantee))
    committed(executed)
    view = read(chain.owner)
    by_kind = {row["kind"]:row for row in view["granted"]}
    require(by_kind["authz"]["limits"][0]["coins"] == [dict(denom=chain.bond, amount="1000000")]
            and by_kind["feegrant"]["allowed_messages"] == [msg], "grant limits after execution")
    require(view["withdrawals"][0]["recipient"] == chain.sender, "reward destination")
    other = read(chain.sender)
    require(other["received"] == view["granted"], "grant indexes differ")
    for rows in (view,other):
        require(any(m["granter"]==chain.owner and m["grantee"]==chain.sender and
                    m["action"]=="execute" and m["message_type"]==msg and
                    bytes(m["tx_hash"]).hex()==executed for m in rows["actions"]), "missing delegated transfer")
    committed(chain.submit("recipient","authz","revoke",chain.sender,msg))
    require([g["kind"] for g in read(chain.owner)["granted"]] == ["feegrant"] and
            [g["kind"] for g in read(chain.sender)["received"]] == ["feegrant"], "revoked grant remained active")
    print("Gaia", chain.capture, "account key, authz spend and revoke, fee allowance and withdrawal checks passed", flush=True)


def exercise(root, stack, chain, full_sample=False, serve=False):
    port = 8080 if serve else PORT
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
        return start([STREAM, "replica"], dict(env("replica"),EDGE_PORT=str(port),
                    EDGE_LOCAL_OBJECTS="1",EDGE_ARCHIVE=str(root/"archive")))
    reader = restore_reader()
    aggregate = start([STREAM, "aggregate"], dict(env("aggregate"), AUDIT_ACTIVE_DIR=str(root/"audit")))
    forwarding = env("forward")
    if chain.fixture:
        forwarding["EVM_RPC"] = "http://127.0.0.1:8545"
    forward = start([STREAM, "forward"], forwarding)
    chain.start()
    capture = []
    if chain.capture == "comet":
        source_env = dict(INDEXER_REGISTRY=str(chain.registry), INDEXER_CHAIN_ID=str(chain.id),
                          INDEXER_SPOOL=str(chain.spool), START_HEIGHT=str(height+1),
                          SOURCE_RPC="http://127.0.0.1:26657", SOURCE_WS="ws://127.0.0.1:26657/websocket",
                          SOURCE_GRPC="http://127.0.0.1:9090")
        capture.append(start([SOURCE, "comet"], source_env))

    def ready():
        require(all(p.poll() is None for p in (aggregate, forward, reader, chain.proc, *capture)), "pipeline stopped")
        return call(port)[0] == 200 and json.loads(run(EDGE, edge, "inspect"))["seq"] > 1
    eventually(ready)
    def address_key(owner):
        return run(EDGE, edge, "key", str(chain.profile["coin_type"]), decode(owner, chain.hrp).hex())
    key = address_key(chain.owner)
    if serve:
        print("Disposable wallet at http://127.0.0.1:8080. Watch",chain.owner, flush=True)
    watcher = subprocess.Popen(["node", "extension/tests/chain.mjs", str(root), key, str(chain.fee), str(port)],
                               start_new_session=True)
    stack.callback(stop, watcher)
    def watching():
        require(watcher.poll() is None, "wallet SDK failed")
        return (root/"watching").exists()
    eventually(watching)
    observed = {}
    def committed(tx, owner=None):
        addr = bytes.fromhex(address_key(owner) if owner else key)
        def find():
            if not ready():
                return False
            query = dict(addr_keys=[list(addr)], include_history=True, include_tips=True)
            p = json.loads(subprocess.check_output([EDGE, "query"], input=canonical(query), env=env("replica")))
            for history in p["history"]:
                for entry in history["entries"]:
                    if bytes(entry["tx_hash"]).hex() == tx:
                        require(entry["code"] == 0, "failed transaction committed")
                        if not owner:
                            # Only time matched heights. A later block's observation
                            # timestamp would make this interval look too short.
                            for tip in p["tips"]:
                                if tip["chain_id"] == chain.id and tip["height"] == entry["height"]:
                                    observed[entry["height"]] = tip["observed_ms"]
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
    changes = {"credited":sent, "delegated":delegated, "unbonded":unbonded}
    if chain.name == "injective":
        sub = "0x" + decode(chain.owner,chain.hrp).hex() + "01".zfill(24)
        eventually(lambda: (root/"unbonded").exists() and watching())
        changes["deposited"] = committed(chain.submit("recipient","exchange","deposit",chain.amount(1),sub))
        eventually(lambda: (root/"deposited").exists() and watching())
        withdrawal = chain.submit("recipient","exchange","withdraw",chain.amount(1),sub)
        changes["withdrawn"] = committed(withdrawal)
        if chain.fixture:
            eventually(lambda: (root/"withdrawn").exists() and watching())
            deployment = chain.create_token()
            changes["minted"] = committed(deployment)
    require(watcher.wait(timeout=25) == 0, "wallet watcher failed")
    require([height,*changes.values()] == sorted({height,*changes.values()}), "out of order commits")
    for marker, h in changes.items():
        if observed.get(h):
            delay = int((root/marker).read_text())-observed[h]
            require(delay >= 0, "wallet update predates observation")
            print(chain.name, marker, "source observation to SDK update (ms)", delay, flush=True)

    # Rebuild an independent two-block sample. The production reader and the
    # ephemeral audit reader must both observe a real committed transfer.
    for reference in ("abci_balance","grpc_all_balances"):
        rpc_env = dict(PATH=os.environ["PATH"], HOME=str(root), SOURCE_RPC="http://127.0.0.1:26657",
                       NO_PROXY="127.0.0.1,localhost")
        if reference == "grpc_all_balances":
            rpc_env["SOURCE_GRPC"] = "http://127.0.0.1:9090"
        result = json.loads(subprocess.check_output([SOURCE, "audit-block", chain.registry,
            str(chain.id), str(sent)], env=rpc_env, timeout=45))
        require(result["height"] == sent and result["reference"] == reference
                and result["balance_comparisons"] == 4, "two-height bank check failed")
        print(chain.name, "isolated block audit", result, flush=True)

    startup = histogram(port)
    if full_sample:
        def current_day():
            status, raw = call(26657, "/status")
            require(status == 200, "cannot read lab time")
            return json.loads(raw)["result"]["sync_info"]["latest_block_time"][:10]
        first = current_day()
        expected = [transfer,*fanout(chain, committed)]
        # Daily bottom-k samples never merge across a UTC rollover.
        if first != current_day():
            print("Lab crossed midnight. Refilling the new day's active sample.", flush=True)
            expected.extend(fanout(chain, committed))
    # Wait for the sampler's next durable batch and require the recipient.
    def sampled():
        for file in (root/"audit").glob(f"chain-{chain.id}-*.json"):
            record = json.loads(file.read_bytes())
            if (len(record["owners"]) == 10000 if full_sample else chain.owner in record["owners"]):
                return record["day"]
        require(aggregate.poll() is None, "origin stopped before sampling")
        return False
    day = eventually(sampled, 120)
    total = histogram(port)
    live = {name: value-startup[name] for name, value in total.items()}
    require(live["count"] > 0, "no steady-state commits sampled")
    print(chain.name, "live source observation to commit", json.dumps(live), flush=True)

    # Recover from the pre-transfer snapshot while the validator continues.
    cut = json.loads(run(EDGE, edge, "inspect"))["seq"]
    stop(reader)
    edge.rename(root/"retired")
    began = time.monotonic()
    reader = restore_reader()
    eventually(lambda: ready() and json.loads(run(EDGE, edge, "inspect"))["seq"] >= cut)
    elapsed = time.monotonic()-began
    require(committed(transfer) == sent, "transfer recovery failed")
    require(committed(unbond) == unbonded, "incomplete replay")
    if chain.downtime:
        validator = json.loads(chain.cli("query","staking","validator",chain.absent_val,
            "--node",chain.rpc,"--output","json"))
        validator = validator.get("validator",validator)
        require(validator.get("jailed") is True and validator["tokens"]=="990000000",
                "missing expected 1% downtime penalty on local chain")
        subprocess.run(["node","extension/tests/chain.mjs",str(root),address_key(chain.absent),
                        str(chain.fee),str(port),"downtime"],timeout=20,check=True)
    if full_sample:
        subprocess.run(["node","extension/tests/history-lab.mjs",str(port),address_key(chain.sender)],
                       input=canonical(expected),timeout=30,check=True)
    if chain.name == "injective":
        require(committed(withdrawal) == changes["withdrawn"], "missing subaccount withdrawal")
        if chain.fixture:
            require(committed(deployment) == changes["minted"], "missing EVM history after restore")
            subprocess.run(["node", "extension/tests/chain.mjs", str(root), key, str(chain.fee),
                            str(port), deployment], timeout=20, check=True)
    nodes = root / "nodes.json"
    nodes.write_bytes(canonical({str(chain.id):"http://127.0.0.1:9090"}))
    subprocess.run([AUDIT], env=dict(env("replica"), EDGE_ARCHIVE=str(root/"archive"),
                   AUDIT_ACTIVE_DIR=str(root/"audit"),
                   AUDIT_DAY=str(day), AUDIT_MINIMUM="10000" if full_sample else "2", AUDIT_NODES=str(nodes)),
                   timeout=120, check=True)
    if chain.profile.get("authority"):
        exercise_permissions(chain, committed, address_key, env("replica"))
    print(chain.name, chain.capture, "export, TLS replication, wallet changes, restore and bank parity passed",
          dict(seed=height, transfer=sent, delegate=delegated, unbond=unbonded,
               recovered_seq=cut, restore_s=round(elapsed,3)), flush=True)
    if serve:
        print("Sending one test coin every few blocks. Press Ctrl-C to remove the lab.",flush=True)
        try:
            while True:
                time.sleep(4)
                require(ready(), "replica unavailable")
                payment = chain.submit("validator","bank","send","validator",chain.owner,chain.amount(1))
                print("Test coin credited at",committed(payment),chain.owner,flush=True)
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chain", choices=PROFILES)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--full-sample", action="store_true",
                        help="send to 10,500 local test accounts and require 10,000 bank matches")
    parser.add_argument("--authority", action="store_true",
                        help="exercise SDK keys, delegated sends, revocation, fee grants and withdrawal addresses on local Gaia")
    parser.add_argument("--fallback", action="store_true",
                        help="run Gaia or Osmosis without the plugin using Comet, gRPC and SDK staking queries")
    parser.add_argument("--downtime", action="store_true",
                        help="include an inactive validator in the new local Gaia network and verify its slash")
    parser.add_argument("--serve", action="store_true",
                        help="serve the demo extension on loopback port 8080 and keep sending local test coins")
    parser.add_argument("--evm-lab", type=Path, metavar="ETHERS_ESM",
                        help="deploy a disposable token on local Injective with the pinned ethers v6.16.0 ESM file")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        chain = Chain(root, stack, args.chain, args.binary, args.evm_lab)
        if args.authority:
            require(args.chain=="gaia", "the permissions lab requires Gaia")
            chain.profile["authority"]=["auth","authz","feegrant","withdraw"]
            chain.env["INDEXER_AUTHORITY"]=",".join(chain.profile["authority"])
        if args.downtime:
            require(args.chain=="gaia","the downtime lab requires Gaia")
            chain.downtime=True
        if args.fallback:
            require(args.chain in ("gaia","osmosis"),"choose Gaia or Osmosis for the fallback lab")
            chain.capture="comet"
            chain.profile.update(adapter="comet",comet_staking=True)
            del chain.env["COSMOS_SDK_ABCI"]
            print("Testing the Comet and gRPC fallback without an ADR-038 listener",flush=True)
        try:
            exercise(root, stack, chain, args.full_sample, args.serve)
        except Exception:
            if chain.log.exists():
                print(chain.log.read_text(errors="replace")[-2600:], flush=True)
            raise
