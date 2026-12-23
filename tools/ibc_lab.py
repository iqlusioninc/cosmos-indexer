"""Relay packets from a disposable Gaia network to Gaia or Osmosis on loopback.

Hermes creates the channel then exits. The indexer, wallet and self-relay tools
take over for the transfer, receive, acknowledgement and timeout refund.
"""
import argparse
import base64
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import select
import subprocess
import tempfile
import time

from address import decode, encode
from broker_smoke import call, eventually, start_cluster, stop
from chain_lab import Chain, EDGE, ORIGIN, PORT, SOURCE, STREAM
import node
from packet import Endpoint, timestamp_ns, unsigned
from packet_state import delivery, reference
import route
from proofs import seal_balance
from replica import recover
from storage import Directory, canonical, publish, require, run
from update_client import prepare_update

GAS = 3000000
CHANNEL = "channel-0"
CLIENT = "07-tendermint-0"
CONNECTION = "connection-0"


def status(port):
    code, raw = call(port, "/status")
    require(code == 200, "missing Comet status")
    return json.loads(raw)["result"]


def ports(index):
    # Keep all 16 listeners below Linux's ephemeral range. A previous node
    # can otherwise borrow a future witness's P2P port as a client socket.
    offset = index * 1000
    return 26657+offset, 9090+offset, 1317+offset


def endpoint(port):
    return f"http://127.0.0.1:{port}"


def diagnostic_counts(root):
    # Database journals also use the .log suffix. Restrict diagnostics to
    # our four text logs and never dump node data or raw transaction text.
    counts = {}
    for side in ("0", "1"):
        for name in ("node.log", "witness/witness.log"):
            file = root / side / name
            if not file.is_file() or file.is_symlink():
                continue
            with file.open("rb") as lines:
                counts[side+"/"+name] = sum(any(marker in line for marker in
                    (b"Error:", b"panic:", b" ERR ")) for line in lines)
    return counts


def generated_account(output, hrp, address):
    # SDK versions route key JSON to different file descriptors. Keep both
    # private, even on a parse error. Some builds emit a warning first.
    decoder = json.JSONDecoder()
    results = []
    decode(address,hrp)
    for line in output.decode(errors="replace").splitlines():
        # Some SDK forks apply the client.toml text format after parsing
        # --output. The lab has already obtained this key's public address.
        if re.fullmatch(r"[a-z]+(?: [a-z]+){23}",line.strip()):
            results.append(dict(address=address,mnemonic=line.strip()))
            continue
        try:
            row, _ = decoder.raw_decode(line.lstrip())
        except ValueError:
            continue
        if isinstance(row,dict) and isinstance(row.get("mnemonic"),str) and row.get("address"):
            results.append(row)
    require(len(results)==1,"expected one disposable account from the chain CLI")
    account=results[0]
    require(account["address"]==address,"mismatched disposable lab account")
    require(len(account["mnemonic"].split()) in (12,15,18,21,24),"invalid generated lab account")
    return account


def configure(config, index, bond, peer="", tx_index=False):
    rpc, grpc, rest = ports(index)
    changes = {
        "app.toml": {("","minimum-gas-prices"):"0"+bond,
                     ("grpc","address"):f"127.0.0.1:{grpc}",
                     ("api","address"):f"tcp://127.0.0.1:{rest}",
                     ("api","enable"):True},
        "config.toml": {("rpc","laddr"):f"tcp://127.0.0.1:{rpc}",
                        ("p2p","laddr"):f"tcp://127.0.0.1:{rpc-1}",
                        ("p2p","addr_book_strict"):False,
                        ("p2p","persistent_peers"):peer,
                        ("p2p","pex"):False,
                        ("p2p","seeds"):"",
                        ("tx_index","indexer"):"kv" if tx_index else "null"},
    }
    for name, edits in changes.items():
        file = config/name
        file.write_text(node.patch(file.read_text(),edits))


class Local(Chain):
    def __init__(self, root, stack, binary, index, name="gaia"):
        root.mkdir()
        super().__init__(root, stack, name, binary)
        self.index = index
        self.id = index+101
        self.network = f"ibclab-{index+1}"
        self.profile.update(id=self.id,network=self.network)
        self.env.update(INDEXER_NETWORK=self.network,INDEXER_CHAIN_ID=str(self.id))
        self.rpc_port, self.grpc, self.rest = ports(index)
        self.witness = ports(index+2)[0]
        self.side = dict(id=self.id, client=CLIENT, connection=CONNECTION, channel=CHANNEL)
        self.nodes = dict(rpc=endpoint(self.rpc_port),rest=endpoint(self.rest))
        self.endpoint = Endpoint(dict(**self.side, **self.nodes, network=self.network, hrp=self.hrp))

    def bootstrap(self, hermes):
        self.init()
        configure(self.home/"config",self.index,self.bond,tx_index=True)
        # The private material of this ephemeral handshake account exists
        # only under this test's temporary HOME. Suppress key command output.
        key = subprocess.run([self.binary,"keys","add","relay","--keyring-backend","test",
                              "--output","json","--home",self.home],cwd=self.root,env=self.env,
                             stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=60)
        require(key.returncode==0,"unable to create disposable account")
        address = self.cli("keys","show","relay","-a","--keyring-backend","test").decode()
        relay = generated_account(key.stdout,self.hrp,address)
        self.relayer = relay["address"]
        mnemonic = self.root/"mnemonic"
        try:
            mnemonic.write_text(relay["mnemonic"])
            hermes("keys","add","--chain",self.network,"--mnemonic-file",str(mnemonic))
        finally:
            mnemonic.unlink(missing_ok=True)
        prefix = ["genesis"] if self.name == "gaia" else []
        self.cli(*prefix,"add-genesis-account",self.relayer,self.amount(10000))
        if self.index == 1:
            # A small genesis can put the random voucher owner last among
            # bank balances. The following reverse-index key has an empty
            # value and cannot be verified by the standard ICS-23 library.
            # Keep an ordinary funded account after the recipient. The
            # recipient itself still has no native balance.
            last = encode(self.hrp, b"\xff" * 20)
            require(last != self.owner, "unexpected fixture address collision")
            self.cli(*prefix,"add-genesis-account",last,self.amount(1))
        self.start()

    def add_witness(self):
        # A second node verifies blocks over P2P and keeps a separate DB.
        root = self.root/"witness"
        home = root/"home"
        root.mkdir()
        env = dict(HOME=str(root),PATH=os.environ["PATH"])
        subprocess.run([self.binary,"init","witness","--chain-id",self.network,"--home",home],
                       env=env,cwd=root,check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        cfg = home/"config"
        (cfg/"genesis.json").write_bytes((self.home/"config/genesis.json").read_bytes())
        stage = root/"staged"
        node.stage(dict(self.profile,adapter="comet"),cfg,stage,1000)
        for name in ("config.toml","app.toml"):
            (cfg/name).write_bytes((stage/name).read_bytes())
        peer = status(self.rpc_port)["node_info"]["id"]+f"@127.0.0.1:{self.rpc_port-1}"
        configure(cfg, self.index+2, self.bond, peer)
        log = self.stack.enter_context((root/"witness.log").open("ab"))
        self.peer = subprocess.Popen([self.binary,"start","--home",home,*self.start_flags], env=env,cwd=root,
                                     stdout=log,stderr=log,start_new_session=True)
        self.stack.callback(stop,self.peer)

    def height(self, witness=False):
        proc = self.peer if witness else self.proc
        require(proc.poll() is None, self.name+" node exited")
        r = status(self.witness if witness else self.rpc_port)
        require(r["node_info"]["network"] == self.network,"network mismatch")
        return int(r["sync_info"]["latest_block_height"])

    def signed(self, path):
        signed = path.with_name("signed.json")
        self.cli("tx","sign",str(path),"--from","relay","--keyring-backend","test",
                 "--chain-id",self.network,"--node",self.rpc,"--sign-mode","direct",
                 "--output-document",str(signed))
        return signed

    def included(self, tx, first):
        # Null tx index. Scan only newly produced blocks for an exact hash.
        cursor = first
        def receipt():
            nonlocal cursor
            tip = self.height()
            while cursor <= tip:
                code, raw = call(self.rpc_port, f"/block?height={cursor}")
                require(code == 200, "missing block")
                block = json.loads(raw)["result"]["block"]
                for i, value in enumerate(block["data"]["txs"] or []):
                    if hashlib.sha256(base64.b64decode(value,validate=True)).hexdigest() == tx:
                        code, raw = call(self.rpc_port, f"/block_results?height={cursor}")
                        # The advertised block may briefly lead the committed
                        # application. Retry this same cursor until it settles.
                        if code != 200 and cursor == tip:
                            return None
                        require(code == 200, "missing receipt")
                        info = json.loads(raw)["result"]
                        require(int(info["height"])==cursor and
                                len(info["txs_results"])==len(block["data"]["txs"]),
                                "mismatched receipt block")
                        result = info["txs_results"][i]
                        require(int(result.get("code",0))==0, "failed tx: "+str(result.get("log")))
                        return cursor
                cursor += 1
            return None
        return eventually(receipt, 30)

    def update(self, proving, minimum):
        # Use a committed header whose application root includes the packet.
        eventually(lambda: proving.height() >= minimum+2, 30)
        height = proving.height()-1
        eventually(lambda: proving.height(True) >= height, 65)
        update = prepare_update(self.endpoint, proving.endpoint, CLIENT, height, self.relayer,
                                endpoint(proving.witness))
        path = self.root/f"update-{height}.json"
        path.write_bytes(canonical(unsigned(update,self.amount(3),GAS)))
        signed = self.signed(path)
        start = self.height()+1
        res = json.loads(self.cli("tx","broadcast",str(signed),"--node",self.rpc,
                                   "--broadcast-mode","sync","--output","json"))
        require(int(res["code"])==0,"update failed CheckTx: "+str(res.get("raw_log")))
        self.included(res["txhash"].lower(),start)
        print("Updated",self.network,CLIENT,"to",proving.network,height,"with peer witness",flush=True)
# Hermes never runs as a packet relayer. It just creates a fresh classic channel.
def hermes_config(chains):
    chains_config = "".join(f"""
[[chains]]
id = '{chain.network}'
type = 'CosmosSdk'
rpc_addr = '{endpoint(chain.rpc_port)}'
grpc_addr = '{endpoint(chain.grpc)}'
event_source = {{ mode = 'push', url = 'ws://127.0.0.1:{chain.rpc_port}/websocket', batch_delay = '100ms' }}
rpc_timeout = '10s'
trusted_node = false
account_prefix = '{chain.hrp}'
key_name = 'relay'
store_prefix = 'ibc'
default_gas = 400000
max_gas = 4000000
gas_multiplier = 1.4
gas_price = {{ price = 1.2, denom = '{chain.bond}' }}
max_msg_num = 20
max_tx_size = 180000
clock_drift = '5s'
max_block_time = '10s'
trusting_period = '1days'
trust_threshold = '1/3'
""" for chain in chains)
    return "[global]\nlog_level = 'warn'\n"+chains_config


def open_channel(root, binary, chains):
    config = root/"hermes.toml"
    config.write_text(hermes_config(chains))
    env = dict(HOME=str(root), PATH=os.environ["PATH"], NO_PROXY="127.0.0.1,localhost")
    def hermes(*args):
        res = subprocess.run([binary, "--config", config, *args], env=env, cwd=root,
                             capture_output=True, timeout=180)
        if res.returncode and args[0] != "keys":
            print((res.stderr+res.stdout).decode(errors="replace")[-1600:], flush=True)
        require(not res.returncode, "Hermes "+args[0]+" failed")
    for chain in chains:
        chain.bootstrap(hermes)
    a,b = chains
    hermes("create","channel","--a-chain",a.network,"--b-chain",b.network,
           "--a-port","transfer","--b-port","transfer","--new-client-connection","--yes")
    for chain in chains:
        info = chain.endpoint.check(CHANNEL,CHANNEL)
        require(info["client"]==CLIENT and info["connection"]==CONNECTION, "unexpected route")
    print("Created one channel. Hermes exited before the first transfer.", flush=True)


def start_indexer(root,stack,chains):
    entries, exports = [], []
    for idx,chain in enumerate(chains):
        # Pin an early block from our own disposable node before the indexer
        # starts. The later root must come from a verified light-client header.
        chain.anchor = json.loads((chain.spool/f"{4:020d}.json").read_bytes())["hash"]
        _, data = chain.seed_data()
        exports.append(data)
        configure(chain.home/"config",chain.index,chain.bond)
        chain.profile["channels"] = {"transfer/"+CHANNEL:chains[1-idx].id}
        entries.append(dict(denom_id=idx+1,chain_id=chain.id,raw_denom=chain.bond,
                            symbol=chain.bond.upper(),decimals=chain.decimals,lifecycle="ACTIVE"))
    # The mainnet route catalog and release registry are never touched.
    registry = dict(chains=[c.profile for c in chains],dictionary=dict(version=1,entries=entries))
    (root/"registry.json").write_bytes(canonical(registry))
    (root/"chains.json").write_bytes(canonical(registry))
    pair = dict(chain_1=chains[0].side,chain_2=chains[1].side)
    pair["sha"] = hashlib.sha1(canonical(pair)).hexdigest()
    (root/"routes.json").write_bytes(canonical([pair]))
    (root/"endpoints.json").write_bytes(canonical({c.network:c.nodes for c in chains}))
    subprocess.run([ORIGIN,"seed",root/"registry.json",root/"writer",root/"archive"],
                   input=b"".join(exports),check=True)
    _, start, env = start_cluster(root,stack)
    subprocess.run([STREAM,"provision"],env=env("admin"),check=True,timeout=30)
    store = Directory(root/"objects")
    publish(store,EDGE,root/"writer","ibc",root/"checkpoint.key")
    raw = subprocess.check_output([STREAM,"bounds"],env=env("replica"),timeout=10)
    recover(store,EDGE,root/"reader","ibc",root/"checkpoint.pem",*map(int,raw.split()))
    (root/"sentries").write_bytes(canonical({str(c.id):endpoint(c.grpc) for c in chains}))
    (root/"access").write_text(secrets.token_hex(32))
    procs = [start([STREAM,"replica"],dict(env("replica"),EDGE_LOCAL_OBJECTS="1",EDGE_SENTRIES=str(root/"sentries"),
                    EDGE_ARCHIVE=str(root/"archive"),EDGE_TOKEN_KEY_FILE=str(root/"access"))),
             start([STREAM,"aggregate"],env("aggregate"))]
    for chain in chains:
        procs.append(start([STREAM,"forward"],dict(env("forward"),INDEXER_SPOOL=str(chain.spool))))
        chain.start()
        chain.add_witness()
    def available():
        require(all(p.poll() is None for p in procs), "pipeline failed")
        return call(PORT)[0]==200 and all(c.height(True)>3 for c in chains)
    eventually(available,90)
    a,b = chains
    def key(c, owner):
        return run(EDGE,root/"reader","key","118",decode(owner,c.hrp).hex())
    (root/"keys.json").write_bytes(canonical([key(a,a.sender),key(b,b.owner)]))
    (root/"addresses.json").write_bytes(canonical([a.sender,b.owner]))
    print("Two nodes, two independent peer witnesses, two forwards and one replica ready",flush=True)


class Wallet:
    """Compare the popup with a fresh independent SDK sync after each stage."""
    def __init__(self, root, stack, browser, native=False):
        self.root = root
        self.browser = None
        self.native = native
        if browser:
            api = endpoint(PORT)
            go_root = subprocess.check_output(["go","env","GOROOT"],text=True).strip()
            subprocess.run(["node","extension/build.mjs","--out-dir",root/"extension"],check=True,timeout=120,
                           env=dict(os.environ, EDGE_URL=api, CDN_URL=api, AUTH_URL=api, EDGE_BACKUP_URL="",
                                    WITH_PROOFS="1",WITH_RELAY_HOST="1" if native else "0",
                                    GOROOT=go_root,CHAIN_REGISTRY=str(root/"registry.json")))
            proc = subprocess.Popen(["node","extension/tests/ibc-browser.mjs",root],
                                    stdin=subprocess.PIPE,stdout=subprocess.PIPE,start_new_session=True)
            self.browser = proc
            stack.callback(proc.stdin.close)
            stack.callback(proc.stdout.close)
            stack.callback(stop,proc)

    def __call__(self, *args):
        control = None
        if not self.browser or args[0] == "observe":
            result = subprocess.check_output(["node","extension/tests/ibc-lab.mjs",self.root,*args],timeout=35)
            control = json.loads(result)
        if not self.browser:
            return control
        p = self.browser
        p.stdin.write(canonical(dict(args=args,control=control))+b"\n")
        p.stdin.flush()
        require(select.select([p.stdout],[],[],60)[0],"browser step timed out")
        raw = p.stdout.readline()
        require(raw,"browser closed before returning a result")
        ui = json.loads(raw)
        if control is not None:
            require(ui["ref"] == control["ref"], "browser saved a different packet")
            return dict(control,ref=ui["ref"])
        return ui

    def finish(self):
        if self.browser:
            self("finish")
            require(self.browser.wait(timeout=15)==0,"browser validation failed")


def local_route(root, record):
    return route.select(*route.read_config(root), record["source_id"], record["channel"],
                        json.loads((root/"endpoints.json").read_bytes()))


def relay(wallet, action, target, record):
    root = wallet.root
    path = root/(action+".json")
    path.write_bytes(canonical(record))
    dest = root/action
    # Compare the independently recovered event hashes to the live indexer
    # for all three operations. Exercise both CLI input modes.
    recovered = reference(local_route(root,record),int(record["sequence"]),action=="ack")
    require(recovered == record, "channel state and wallet disagree about the packet")
    how = (["--journey",path] if action == "timeout" else
           ["--packet",str(record["source_id"]),record["channel"],record["sequence"]])
    subprocess.run(["python3","tools/self_relay.py",action,*how,
                    "--signer",target.relayer,"--fee",target.amount(3),"--gas-limit",str(GAS),
                    "--out",dest,"--config",root,"--endpoints",root/"endpoints.json"],
                   check=True,timeout=60)
    unsigned = dest/"unsigned.json"
    if wallet.native:
        require(wallet("prepare",action)==dict(matched=True),"different browser plan")
        download=dest/"browser-unsigned.json"
        require(json.loads(download.read_bytes())==json.loads(unsigned.read_bytes()),
                "browser and CLI signing inputs disagree")
        unsigned=download
    signed = target.signed(unsigned)
    value = target.cli("tx","encode",str(signed)).decode()
    base64.b64decode(value,validate=True)
    (dest/"signed.b64").write_text(value)
    first = target.height()+1
    receipt = wallet("submit", action)
    at = target.included(receipt["hash"],first)
    print(action, "proof verified, signature reviewed, simulation and commit passed at", at, flush=True)
    return at
def transfer(wallet, sender, destination, coins, seq, lifetime):
    begin = sender.height()+1
    deadline = time.time_ns()+lifetime*10**9
    tx = sender.submit("validator","ibc-transfer","transfer","transfer",CHANNEL,
                       destination.owner,sender.amount(coins),"--absolute-timeouts",
                       "--packet-timeout-height","0-0","--packet-timeout-timestamp",str(deadline),
                       gas=900000)
    h = sender.included(tx,begin)
    wallet_state = wallet("observe",str(seq),"IBC_IN_FLIGHT","no")
    ref = wallet_state["ref"]
    require(ref["packet"] == dict(height=str(h),hash=tx) and ref["ack"] is None,
            "wallet lost the original send record")
    return h,deadline,wallet_state


def verify_voucher(root, wallet, dest, received, bond):
    height = received+1
    rpc = dest.nodes["rpc"]
    eventually(lambda: dest.height(True) > height, 60)
    header = json.loads(subprocess.check_output(["cosmos-header","-chain",dest.network,
        "-primary",rpc,"-witness",endpoint(dest.witness),"-trust-period","15m",
        "-trust-height","4","-trust-hash",dest.anchor,"-height",str(height)],timeout=95))
    require(header["network"]==dest.network and int(header["height"])==height, "wrong proof header")
    trace = f"transfer/{CHANNEL}/{bond}".encode()
    voucher = "ibc/"+hashlib.sha256(trace).hexdigest().upper()
    raw = decode(dest.owner,dest.hrp)
    # The receiving account has only the voucher and no native tokens.
    for denom, absent in [(voucher, False),(dest.bond, True)]:
        seal_balance(rpc,header,raw,denom,root/"archive",absent)
    (root/"proof-input.json").write_bytes(canonical(dict(header=header,voucher=voucher,bond=dest.bond)))
    require(wallet("verify")==dict(verified=2,rejected=1),"unexpected proof result")


def exercise(root, stack, gaiad, hermes, browser=False, osmosis=None, native=False):
    chains = [Local(root/"0",stack,gaiad,0),
              Local(root/"1",stack,osmosis or gaiad,1,"osmosis" if osmosis else "gaia")]
    a,b = chains
    print("Starting local IBC test from",a.name,"to",b.name,flush=True)
    open_channel(root,hermes,chains)
    start_indexer(root,stack,chains)
    wallet = Wallet(root,stack,browser,native)
    before = wallet("observe","initial")
    require(int(before["from"]) > 10000000 and before["to"] == "0","unexpected initial portfolio")
    sent,_,pending = transfer(wallet,a,b,7,1,240)
    require(pending["to"]=="0", "premature IBC credit")
    b.update(a,sent)
    received = relay(wallet,"recv",b,pending["ref"])
    credited = wallet("observe","1","COMPLETED","no")
    require(credited["to"]=="7000000" and credited["ref"]["ack"]["height"]==str(received),
            "incorrect destination balance or ack reference")
    a.update(b,received)
    acknowledged = relay(wallet,"ack",a,credited["ref"])
    finished = wallet("observe","1","COMPLETED","yes")
    require(finished["to"]=="7000000" and finished["ref"] is None and
            pending["uid"]==credited["uid"]==finished["uid"], "duplicate or unacknowledged journey")
    print("7 STAKE delivered exactly once, acknowledged under one wallet journey",flush=True)
    eventually(lambda: a.height() > acknowledged)
    positions=delivery(local_route(root,pending["ref"]))
    require(positions == [str(a.id),CHANNEL,CHANNEL,"1",str(sent),str(received),str(acknowledged)],
            "channel state and committed packet coordinates differ")
    print("IBC state search found all three heights with tx indexing disabled",flush=True)
    check = json.loads(subprocess.check_output(
        [SOURCE, "audit-ibc", root/"registry.json", *positions],
        env=dict(PATH=os.environ["PATH"], HOME=str(root), NO_PROXY="127.0.0.1,localhost",
                 SOURCE_RPC=endpoint(a.rpc_port), DESTINATION_RPC=endpoint(b.rpc_port)),
        timeout=60))
    require(check["credit_matches"] and check["wallet_checks"] == 6
            and check["blocks"] == acknowledged - sent + 3, "incomplete IBC audit")
    print("Isolated IBC replay verified",check,flush=True)

    # Withhold a second receive, prove non-receipt after expiration, then
    # check the actual bank refund. Relayer fees use a separate signer.
    _,deadline,pending = transfer(wallet,a,b,3,2,8)
    def expired():
        info = status(b.rpc_port)["sync_info"]
        return (int(info["latest_block_height"])
                if timestamp_ns(info["latest_block_time"]) > deadline else None)
    timeout_height = eventually(expired,30)
    a.update(b,timeout_height)
    relay(wallet,"timeout",a,pending["ref"])
    refunded = wallet("observe","2","TIMED_OUT","no")
    require(int(refunded["from"])-int(pending["from"]) == 3000000 and refunded["to"]=="7000000"
            and refunded["uid"]==pending["uid"] and refunded["ref"] is None,
            "expected a single committed source refund")
    print("3 STAKE timeout refund committed, destination unchanged",flush=True)
    if browser:
        verify_voucher(root,wallet,b,received,a.bond)
    wallet.finish()


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gaiad",type=Path)
    parser.add_argument("hermes",type=Path)
    parser.add_argument("--osmosis",type=Path,metavar="OSMOSISD",
                        help="use the instrumented Osmosis binary on the receiving side")
    parser.add_argument("--browser",action="store_true",
                        help="from a source checkout, run the MV3 UI in a temporary Chromium profile")
    parser.add_argument("--native",action="store_true",
                        help="also generate and sign the popup download with a disposable local helper")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        root = Path(tmp)
        try:
            exercise(root,stack,args.gaiad.resolve(strict=True),args.hermes.resolve(strict=True),
                     args.browser or args.native,args.osmosis,args.native)
        except Exception:
            print("Node error counts", diagnostic_counts(root), flush=True)
            raise
