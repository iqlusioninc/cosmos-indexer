import json
import unittest
from unittest.mock import patch

from ibc_sample import discover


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
