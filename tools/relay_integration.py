"""Run the packaged CLI on two loopback gateways with real two-level ICS-23 proofs.

The proofs represent synthetic, independent snapshots. This test exercises HTTP,
packet discovery, the CLI's native verifier, and transaction preparation without
access to a keyring, a public chain, or an account with funds.
"""
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import tarfile
from tempfile import TemporaryDirectory
from threading import Thread

from address import encode
from package_relay import OUT, PREFIX
from proofs import b64, un64
import route
from storage import require


TXS = {"source": b"synthetic send", "destination": b"synthetic receipt"}
BLOCKS = {"source": "200", "destination": "301"}
STAMP = "2026-12-15T00:00:00.123456789Z"
CHANNEL = "channel-141"
ROUTE = route.select(*route.read_config(), 1, CHANNEL)


class Gateway:
    def __init__(self, proofs, mode, tamper):
        self.proofs = proofs
        self.mode = mode
        self.tamper = tamper
        self.row = proofs["cases"][mode]
        self.prover = "source" if mode == "recv" else "destination"
        self.revision = "4" if mode == "recv" else "1"
        self.height = {"recv": "215", "ack": "321", "timeout": "1001"}[mode]
        self.queries = 0

    def event(self, send):
        attrs = dict(packet_src_port="transfer", packet_dst_port="transfer",
                     packet_sequence="17", packet_src_channel=CHANNEL, packet_dst_channel="channel-0",
                     packet_timeout_height="1-999", packet_timeout_timestamp="0",
                     packet_data_hex=un64(self.proofs["packet"]).hex())
        if not send:
            attrs["packet_ack_hex"] = un64(self.proofs["ack"]).hex()
        return dict(type="send_packet" if send else "write_acknowledgement",
                    attributes=[dict(key=k, value=v) for k, v in attrs.items()])

    def rpc(self, side, method, params):
        if method == "abci_query":
            req = self.row["request"]
            qheight = str(int(self.height)-1)
            require(side == self.prover and params == dict(
                path="/store/ibc/key", prove=True, height=qheight, data=un64(req["key"]).hex().upper()),
                "wrong height or proof selector")
            self.queries += 1
            ops = [dict(type="ics23:iavl", key=req["key"], data=self.row["ops"][0]),
                   dict(type="ics23:simple", key=b64(b"ibc"), data=self.row["ops"][1])]
            return dict(response=dict(code=0, height=qheight, key=req["key"],
                                      value=req["value"] or None, proofOps=dict(ops=ops)))
        height = params.get("height", "320")
        require(height == BLOCKS[side] or (side == "destination" and not params), "wrong block")
        if method == "block":
            header = dict(chain_id=ROUTE[side]["network"], height=height, time=STAMP)
            return dict(block=dict(header=header, data=dict(txs=[b64(TXS[side])])))
        require(method == "block_results", "unexpected method")
        return dict(height=height, txs_results=[dict(code=0, events=[self.event(side=="source")])])

    def rest(self, side, path):
        local = ROUTE[side]
        peer = ROUTE["source" if side == "destination" else "destination"]
        base = "channel/v1/channels/" + local["channel"] + "/ports/transfer"
        if path == base:
            return dict(channel=dict(state="STATE_OPEN", ordering="ORDER_UNORDERED", version="ics20-1",
                        connection_hops=[local["connection"]],
                        counterparty=dict(port_id="transfer", channel_id=peer["channel"])))
        if path == base + "/packet_commitments/17" and side == "source":
            return dict(commitment=self.proofs["cases"]["recv"]["request"]["value"])
        if path == base + "/packet_receipts/17" and side == "destination":
            return dict(received=False)
        if path == "connection/v1/connections/" + local["connection"]:
            counterparty = dict(client_id=peer["client"], connection_id=peer["connection"],
                                prefix=dict(key_prefix=b64(b"ibc")))
            return dict(connection=dict(state="STATE_OPEN", client_id=local["client"],
                                        delay_period="0", counterparty=counterparty))
        require(side != self.prover, "read consensus state from the wrong chain")
        client = local["client"]
        if path == "client/v1/client_status/" + client:
            return dict(status="Active")
        if path == "client/v1/client_states/" + client:
            height = dict(revision_number=self.revision, revision_height=self.height)
            return dict(client_state=dict(chain_id=peer["network"], latest_height=height))
        require(path == f"client/v1/consensus_states/{client}/revision/{self.revision}/height/{self.height}",
                "unexpected REST path")
        root = b64(bytes(32)) if self.tamper else self.row["request"]["root"]
        return dict(consensus_state=dict(timestamp=STAMP, root=dict(hash=root)))


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, value):
        raw = json.dumps(value).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        side, path = self.path[1:].split("/ibc/core/")
        self.reply(self.server.gateway.rest(side, path))

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.reply(dict(id=1, jsonrpc="2.0", result=self.server.gateway.rpc(
            self.path[1:], request["method"], request["params"])))


def run(work, url, gateway):
    mode = gateway.mode
    source = mode != "recv"
    net = ROUTE["source" if source else "destination"]
    endpoints = {c["network"]: dict(rpc=url+"/"+side, rest=url+"/"+side) for side, c in ROUTE.items()}
    journey = dict(source_id=1, channel=CHANNEL, sequence="17", ack=None)
    for side, field in (("source", "packet"), ("destination", "ack")):
        if field == "packet" or mode == "ack":
            journey[field] = dict(height=BLOCKS[side], hash=sha256(TXS[side]).hexdigest())
    for file, data in [("endpoints.json", endpoints), ("wallet.json", journey)]:
        (work/file).write_text(json.dumps(data))
    out = work/(mode + ("-invalid" if gateway.tamper else ""))
    signer = encode(net["hrp"], bytes([19])*20)
    cli = work/PREFIX/"cosmos-self-relay"
    result = subprocess.run([cli, mode, "--journey", "wallet.json", "--endpoints", "endpoints.json",
                             "--signer", signer, "--fee", "125uatom" if source else "125uosmo",
                             "--gas-limit", "200000", "--out", out],
                            cwd=work, capture_output=True, text=True, timeout=20,
                            env=dict(PATH=os.defpath, HOME=str(work), NO_PROXY="127.0.0.1"))
    require(gateway.queries == 1, "expected exactly one proof query. " + result.stderr)
    if gateway.tamper:
        require(result.returncode != 0 and "proof verification failed" in result.stderr and not out.exists(),
                "unexpected outcome for wrong trusted root")
        return
    require(result.returncode == 0, result.stderr)
    plan = json.loads((out/"plan.json").read_bytes())
    tx = json.loads((out/"unsigned.json").read_bytes())
    msg = plan["message"]
    kind, proof = {"recv": ("MsgRecvPacket", "proof_commitment"),
                   "ack": ("MsgAcknowledgement", "proof_acked"),
                   "timeout": ("MsgTimeout", "proof_unreceived")}[mode]
    require(plan["network"] == net["network"] and msg["signer"] == signer and
            msg["@type"] == "/ibc.core.channel.v1."+kind and
            msg[proof] == gateway.row["request"]["proof"] and
            msg["proof_height"]["revision_height"] == gateway.height and
            msg["packet"]["data"] == gateway.proofs["packet"] and
            tx["body"]["messages"] == [msg] and tx["signatures"] == [], "invalid plan or transaction")


def main():
    proofs = json.loads(Path(os.environ["RELAY_PROOF_FIXTURES"]).read_bytes())
    with TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Handler) as http:
        work = Path(tmp)
        with tarfile.open(OUT) as tar:
            tar.extractall(path=work, filter="data")
        thread = Thread(target=http.serve_forever, daemon=True)
        thread.start()
        try:
            for mode in ("recv", "ack", "timeout"):
                for tamper in (False, True):
                    http.gateway = Gateway(proofs, mode, tamper)
                    run(work, f"http://127.0.0.1:{http.server.server_port}", http.gateway)
                print(f"{mode} prepared and wrong root rejected by packaged native verifier")
        finally:
            http.shutdown()
            thread.join()


if __name__ == "__main__":
    main()
