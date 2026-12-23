import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from ibc_sample import discover, wallet


def result(kind, sequence, height, **extra):
    fields=dict(packet_src_port="transfer",packet_src_channel="channel-141",packet_dst_port="transfer",
                packet_dst_channel="channel-0",packet_sequence=str(sequence),**extra)
    event={"type":kind,"attributes":[{"key":k,"value":v} for k,v in fields.items()]}
    return dict(height=str(height),tx_result=dict(events=[event]))


def samples():
    packet=json.dumps({"receiver":"osmo1sample","amount":"7","denom":"uatom"})
    return [
        {"node_info":{"network":"cosmoshub-4"},"sync_info":{"latest_block_height":"700","catching_up":False}},
        {"node_info":{"network":"osmosis-1"},"sync_info":{"latest_block_height":"900","catching_up":False}},
        {"txs":[result("acknowledge_packet",7,687)]},
        {"txs":[result("send_packet",7,680,packet_data_hex=packet.encode().hex())]},
        {"txs":[result("write_acknowledgement",7,850,packet_ack='{"result":"AQ=="}')]},
    ]


class Delivery(unittest.TestCase):
    def test_wallet_never_replays_incomplete_observations(self):
        with TemporaryDirectory() as tmp,patch("ibc_sample.start_cluster") as cluster:
            root=Path(tmp)
            folder=root/"sample"
            folder.mkdir()
            for blocks,checks,credit in ((4,5,True),(4,6,False),(68,6,True)):
                report=dict(blocks=blocks,wallet_checks=checks,credit_matches=credit)
                (folder/"expected.json").write_text(json.dumps(dict(report=report)))
                with self.assertRaisesRegex(ValueError,"incomplete packet"):
                    wallet(root)
            self.assertFalse(cluster.called)

    @patch.dict(os.environ, SOURCE_RPC="untrusted", EDGE_SENTRIES="untrusted")
    @patch("ibc_sample.call",return_value=(200,b""))
    @patch("ibc_sample.subprocess.run")
    @patch("ibc_sample.start_cluster")
    def test_wallet_has_no_external_sentries_or_provider_credentials(self,cluster,run,call):
        class Process:
            def poll(self):return None
        def launch(cmd,env):
            self.assertNotIn("EDGE_SENTRIES",env)
            self.assertNotIn("SOURCE_RPC",env)
            self.assertEqual(env["STREAM_BOOTSTRAP"],"empty")
            return Process()
        cluster.return_value=([],launch,lambda role:dict(os.environ))
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            folder=root/"sample"
            folder.mkdir()
            report=dict(blocks=4,wallet_checks=6,credit_matches=True)
            (folder/"expected.json").write_text(json.dumps(dict(report=report)))
            (folder/"registry.json").write_text("{}")
            wallet(root)
            self.assertEqual(run.call_args.args[0][0],"node")
            self.assertEqual(call.call_args.args[0],18080)
            self.assertEqual(os.environ["SOURCE_RPC"],"untrusted")

    @patch("packet_state.rpc")
    def test_use_index_for_heights_only(self,rpc):
        replies=samples()
        # Never combine packet attributes from different events in one tx.
        replies[3]["txs"].insert(0,result("send_packet",8,683))
        rpc.side_effect=replies
        values=discover(1,"channel-141","a","b")
        self.assertEqual(values,["1","channel-141","channel-0","7","680","850","687"])
        self.assertEqual([c.args[0] for c in rpc.call_args_list],["a","b","a","a","b"])
        self.assertIn("packet_sequence='7'",rpc.call_args_list[-1].args[2]["query"])

    @patch("packet_state.rpc")
    def test_never_use_failed_or_wrong_network_results(self,rpc):
        for step in (2,3,4):
            replies=samples()
            replies[step]["txs"][0]["tx_result"]["code"]=4
            rpc.side_effect=replies
            with self.assertRaisesRegex(ValueError,"no recent"):
                discover(1,"channel-141","a","b")
        replies=samples()
        replies[1]["node_info"]["network"]="unexpected"
        rpc.side_effect=replies
        with self.assertRaisesRegex(ValueError,"wrong network"):
            discover(1,"channel-141","a","b")
        with self.assertRaisesRegex(ValueError,"reviewed"):
            discover(1,"channel-141' OR '","a","b")

    @patch("packet_state.rpc")
    def test_exclude_forwarded_and_refunded_transfers(self,rpc):
        for i in (3,4):
            replies=samples()
            replies[i]["txs"][0]["tx_result"]["events"][0]["attributes"][-1]["value"]=(
                b'{"receiver":"osmo1demo","memo":"swap"}'.hex() if i==3 else '{"error":"not received"}')
            rpc.side_effect=replies
            with self.assertRaisesRegex(ValueError,"no recent"):
                discover(1,"channel-141","a","b")
