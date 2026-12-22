import hashlib
from unittest import TestCase, mock

import packet
from proofs import fetch, b64


class Node:
    def __init__(self, name, case):
        self.network = name + "-1"
        self.config = dict(hrp=name, id=1 if name == "source" else 2, rpc="http://127.0.0.1:26657")
        self.case = case
        self.received = False
        self.height = "12"

    def check(self, name, other):
        return dict(client="07-tendermint-1",other_client="07-tendermint-1",
                    connection="connection-1", other_connection="connection-1")

    def consensus(self, client, network):
        return dict(revision_number="1", revision_height=self.height), dict(time_ns=1)

    def live_commitment(self, p):
        return hashlib.sha256(bytes(15) + b"\x01" + bytes(7) + b"\x0c" + hashlib.sha256(b"abc").digest()).digest()

    def unreceived(self, p):
        return not self.received

    def proof(self, header, key, absent):
        value = self.live_commitment(None)
        if key.startswith("acks/"):
            value = hashlib.sha256(b"ack").digest()
        if absent:
            value = b""
        self.key = key
        return dict(absent=absent, proof="AQ==", value=b64(value))


class Packets(TestCase):
    def setUp(self):
        self.src = Node("source", self)
        self.dst = Node("dest", self)
        self.p = dict(sequence="3", source_port="transfer", source_channel="channel-1",
                      destination_port="transfer", destination_channel="channel-2", data="YWJj",
                      timeout_height=dict(revision_number="1", revision_height="12"), timeout_timestamp="0")

    def test_recv_timeout_and_ack(self):
        tip = dict(chain_id="dest-1", height="11", time="2026-10-25T00:00:00.123456789Z")
        with mock.patch("packet.request", return_value={"result": {"block": {"header": tip}}}):
            recv = packet.prepare(self.src, self.dst, self.p, "recv", "dest1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq5jn059")
            self.assertEqual(recv["network"], "dest-1")
            self.assertEqual(self.src.key, "commitments/ports/transfer/channels/channel-1/sequences/3")
            tip["height"] = "12"
            with self.assertRaisesRegex(ValueError, "timed out"):
                packet.prepare(self.src, self.dst, self.p, "recv", "dest1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq5jn059")
        timeout = packet.prepare(self.src, self.dst, self.p, "timeout", "source1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq4sephr")
        self.assertIn("proof_unreceived", timeout["message"])
        self.assertEqual(timeout["message"]["next_sequence_recv"], "3")
        self.assertEqual(self.dst.key, "receipts/ports/transfer/channels/channel-2/sequences/3")
        self.dst.received = True
        with self.assertRaisesRegex(ValueError, "already received"):
            packet.prepare(self.src, self.dst, self.p, "timeout", "source1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq4sephr")
        ack = packet.prepare(self.src, self.dst, self.p, "ack", "source1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq4sephr", "YWNr")
        self.assertIn("proof_acked", ack["message"])
        self.assertEqual(self.dst.key, "acks/ports/transfer/channels/channel-2/sequences/3")

    def test_commitment_and_consensus_checks(self):
        self.src.height = "11"
        with self.assertRaisesRegex(ValueError, "reached timeout"):
            packet.prepare(self.src, self.dst, self.p, "timeout", "source1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq4sephr")
        with self.assertRaisesRegex(ValueError, "changed"):
            packet.prepare(self.src, self.dst, dict(self.p, data="AQ=="), "timeout", "source1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq4sephr")
        self.assertEqual(packet.timestamp_ns("1970-01-01T00:00:01.000000009Z"), 1000000009)

    def test_proof_path_height_and_verifier_boundary(self):
        h = dict(height="100", app_hash="bb"*32)
        ops = [dict(type="ics23:iavl", key=b64(b"key"), data=b64(b"A")),
               dict(type="ics23:simple", key=b64(b"bank"), data=b64(b"B"))]
        response = dict(code=0, height="99", key=b64(b"key"), value=b64(b"42"), proofOps={"ops": ops})
        verify = mock.Mock()
        with mock.patch("proofs.request", return_value={"result": {"response": response}}):
            fetch("url", h, "bank", b"key", verify=verify)
            verify.assert_called_once_with(bytes.fromhex("bb"*32), "bank", b"key", b"42", False, b"\x0a\x01A\x0a\x01B")
            response.pop("code")
            fetch("url", h, "bank", b"key", verify=verify)
            for code in (1, False, None, "0"):
                with self.assertRaisesRegex(ValueError, "failed query"):
                    fetch_with_code = dict(response, code=code)
                    with mock.patch("proofs.request", return_value={"result":{"response":fetch_with_code}}):
                        fetch("url", h, "bank", b"key", verify=verify)
            with self.assertRaises(ValueError):
                fetch("url", h, "bank", b"other", verify=verify)
            with self.assertRaises(ValueError):
                fetch("url", h, "bank", b"key", absent=True, verify=verify)
            response["height"] = "98"
            with self.assertRaises(ValueError):
                fetch("url", h, "bank", b"key", verify=verify)

    def test_unsigned_envelope_requires_explicit_fee_and_limit(self):
        plan = {"message": {"@type": "/ibc.core.channel.v1.MsgRecvPacket"}}
        raw = packet.unsigned(plan, "12345uosmo", 250000)
        self.assertEqual(raw["body"]["messages"], [plan["message"]])
        self.assertEqual(raw["auth_info"]["fee"]["amount"], [{"denom":"uosmo","amount":"12345"}])
        self.assertEqual(raw["auth_info"]["fee"]["gas_limit"], "250000")
        for fee,gas in [("0uatom", 20), ("10uatom", 0), ("-3uatom", 10), ("1uatom,5usdc", 999)]:
            with self.assertRaises(ValueError):
                packet.unsigned(plan,fee,gas)

    def test_reject_signer_checksum_and_unrelated_connection(self):
        with self.assertRaisesRegex(ValueError, "checksum"):
            packet.prepare(self.src, self.dst, self.p, "timeout", "source1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq")
        bad = self.src.check("", "")
        bad["connection"] = "connection-42"
        with mock.patch.object(self.src, "check", return_value=bad):
            with self.assertRaisesRegex(ValueError, "connection pair"):
                packet.prepare(self.src, self.dst, self.p, "timeout", "source1test")

    def test_index_free_packet_extraction(self):
        from events import extract
        config = dict(rpc="http://127.0.0.1:26657", network="source-1")
        attributes = dict(packet_src_port="transfer",packet_src_channel="channel-1", packet_dst_port="transfer",
                          packet_dst_channel="channel-2",packet_timeout_height="1-12",packet_timeout_timestamp="0",
                          packet_sequence="3", packet_data_hex="616263")
        event = dict(type="send_packet",attributes=[dict(key=k,value=v) for k,v in attributes.items()])
        tx = hashlib.sha256(b"test").hexdigest()
        block = dict(block=dict(header=dict(chain_id="source-1",height="7"),data=dict(txs=[b64(b"test")])))
        outputs = dict(height="7",txs_results=[dict(code=0,events=[event])])
        def rpc(_,body):
            return {"result": block if body["method"]=="block" else outputs}
        with mock.patch("events.request", side_effect=rpc):
            self.assertEqual(extract(config,7,tx,"send_packet"),self.p)
            outputs["txs_results"][0].pop("code")
            self.assertEqual(extract(config,7,tx,"send_packet"),self.p)
            outputs["txs_results"][0]["code"] = 3
            with self.assertRaisesRegex(ValueError, "transaction failed"):
                extract(config,7,tx,"send_packet")
            outputs["txs_results"][0]["code"] = 0
            with self.assertRaisesRegex(ValueError,"matching transaction"):
                extract(config,7,"aa"*32,"send_packet")
            outputs["txs_results"][0]["events"].append(event)
            with self.assertRaisesRegex(ValueError,"one matching packet"):
                extract(config,7,tx,"send_packet")
