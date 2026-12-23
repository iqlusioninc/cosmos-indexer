import hashlib
import os
import unittest
from unittest.mock import patch

import packet_state as state
from proofs import b64


class PacketState(unittest.TestCase):
    def test_shared_rpc_audit_pacing_is_explicit_and_bounded(self):
        with patch("events.time.sleep") as delay,patch.dict(os.environ,{"AUDIT_RPC_DELAY_MS":"1500"}):
            state.events.pace()
            delay.assert_called_once_with(1.5)
            os.environ["AUDIT_RPC_DELAY_MS"]="99999"
            with self.assertRaisesRegex(ValueError,"DELAY_MS"):
                state.events.pace()

    def setUp(self):
        self.selected=dict(source=dict(network="a-1",id=1,hrp="a",channel="channel-4",rpc="a"),
                           destination=dict(network="b-1",id=2,hrp="b",channel="channel-9",rpc="b"))
        self.ack=b'{"result":"AQ=="}'
        self.output=b'{"receiver":"b1sample","denom":"stake","amount":"7"}'
        self.tx={"a":b"send","b":b"receive"}
        self.acknowledged=196
        self.received=230
        self.receipt=230
        self.commitment=b"x"*32
        self.calls=[]

    def rpc(self,url,method,params):
        if method=="block":
            self.assertEqual((url,params["height"]),("b","250"))
            return dict(block=dict(header=dict(height="250",chain_id="b-1",time="2026-01-01T00:00:00Z")))
        if method=="status":
            return dict(node_info={"network":url+"-1"},
                        sync_info=dict(latest_block_height="201" if url=="a" else "251",catching_up=False))
        self.assertEqual(method,"abci_query")
        self.assertFalse(params["prove"])
        self.assertEqual(params["path"],"/store/ibc/key")
        key=bytes.fromhex(params["data"])
        h=int(params["height"])
        self.calls.append((url,h,key))
        if key==b"nextSequenceSend/ports/transfer/channels/channel-4":
            value=(9 if h>=189 else 8).to_bytes(8,"big")
        elif key==b"commitments/ports/transfer/channels/channel-4/sequences/8":
            value=self.commitment if 189<=h<self.acknowledged else b""
        elif key==b"receipts/ports/transfer/channels/channel-9/sequences/8":
            value=b"\x01" if h>=self.receipt else b""
        elif key==b"acks/ports/transfer/channels/channel-9/sequences/8":
            value=hashlib.sha256(self.ack).digest() if h>=self.received else b""
        else:
            self.fail(key)
        return {"response":dict(height=str(h),key=b64(key),value=b64(value) if value else None)}

    def events(self,url,body):
        h=body["params"]["height"]
        self.assertEqual(h,"189" if url=="a" else "230")
        if body["method"]=="block":
            return {"result":{"block":{"header":dict(height=h,chain_id=url+"-1"),
                                       "data":{"txs":[b64(b"other"),b64(self.tx[url])]}}}}
        self.assertEqual(body["method"],"block_results")
        fields=dict(packet_sequence="8",packet_src_port="transfer",packet_dst_port="transfer",
                    packet_src_channel="channel-4",packet_dst_channel="channel-9",
                    packet_data_hex=self.output.hex(),packet_ack_hex=self.ack.hex())
        event=dict(type="send_packet" if url=="a" else "write_acknowledgement",
                   attributes=[dict(key=k,value=v) for k,v in fields.items()])
        return {"result":dict(height=h,txs_results=[dict(code=1,events=[event]),dict(events=[event])])}

    def test_find_a_single_successful_delivery_and_both_transition_edges(self):
        with patch("packet_state.rpc",side_effect=self.rpc),patch("events.request",side_effect=self.events):
            self.assertEqual(state.delivery(self.selected),["1","channel-4","channel-9","8","189","230","196"])
            self.assertEqual(len(self.calls),len(set(self.calls)))
            self.assertLess(len(self.calls),32)
            self.output=b'{"receiver":"b1sample","memo":"forward"}'
            with self.assertRaisesRegex(ValueError,"no recent"):
                state.delivery(self.selected,8)
            self.ack=b'{"error":"failed"}'
            with self.assertRaisesRegex(ValueError,"no recent"):
                state.delivery(self.selected,8)

    def test_recover_receive_and_ack_without_export_or_tx_index(self):
        with patch("packet_state.rpc",side_effect=self.rpc),patch("events.request",side_effect=self.events):
            with self.assertRaisesRegex(ValueError,"no live packet"):
                state.reference(self.selected,8,False)
            self.acknowledged=201
            send=dict(height="189",hash=hashlib.sha256(b"send").hexdigest())
            record=state.reference(self.selected,8,False)
            self.assertEqual(record,dict(source_id=1,channel="channel-4",sequence="8",packet=send,ack=None))
            # A negative acknowledgement can be relayed to obtain a refund.
            self.ack=b'{"error":"failed"}'
            ack=state.reference(self.selected,8,True)["ack"]
            self.assertEqual(ack,dict(height="230",hash=hashlib.sha256(b"receive").hexdigest()))
            self.received=252
            with self.assertRaisesRegex(ValueError,"not yet confirmed"):
                state.reference(self.selected,8,True)

    def test_reject_pruning_wrong_heights_and_malformed_state(self):
        with patch("packet_state.rpc",side_effect=self.rpc):
            source=state.Channel(self.selected["source"])
        row=dict(height="200",key=b64(b"nextSequenceSend/ports/transfer/channels/channel-4"),
                 value=b64((9).to_bytes(8,"big")))
        for change in ({"height":"201"},{"key":b64(b"other")},{"code":1},{"value":b64(b"bad")},{"value":None}):
            with patch("packet_state.rpc",return_value={"response":dict(row,**change)}):
                source.cache.clear()
                with self.assertRaises(ValueError):
                    source.next_send(200)

    def test_status_uses_destination_height_and_ack_over_timeout(self):
        item=dict(source_port="transfer",destination_port="transfer",source_channel="channel-4",
                  destination_channel="channel-9",sequence="8",timeout_timestamp="0",data=b64(b"abc"),
                  timeout_height=dict(revision_number="1",revision_height="251"))
        def inspect():
            self.commitment=state.packet.commitment(item)
            return state.inspect_packet(self.selected,8,(189,"aa"*32))
        with patch("packet_state.rpc",side_effect=self.rpc), patch("events.extract",return_value=item), \
             patch("packet.validate_route"),patch("packet.prepare") as prepare:
            self.assertEqual(inspect()["state"],"no_commitment")
            self.acknowledged=400
            self.receipt=self.received=260
            result=inspect()
            self.assertEqual((result["action"],result["signing_network"]),("recv","b-1"))
            self.assertFalse(result["proof_verified"])
            item["timeout_height"]["revision_height"]="250"
            self.assertEqual(inspect()["action"],"timeout")
            self.receipt=249
            self.assertEqual(inspect()["state"],"waiting_for_ack")
            self.received=250
            self.assertEqual(inspect()["action"],"ack")
            self.receipt=251
            with self.assertRaisesRegex(ValueError,"without a receipt"):
                inspect()
            self.commitment=b"y"*32
            with self.assertRaisesRegex(ValueError,"unrelated send"):
                state.inspect_packet(self.selected,8,(189,"aa"*32))
            prepare.assert_not_called()

    def test_state_search_is_bounded(self):
        for known in (2,2049,4000):
            self.assertEqual(state.transition(known+45,lambda h:h>=known),known)
        with self.assertRaisesRegex(ValueError,"older"):
            state.transition(10000,lambda h:h<11000)
        with self.assertRaisesRegex(ValueError,"not yet confirmed"):
            state.transition(100,lambda h:h>100)
        with self.assertRaisesRegex(ValueError,"absent"):
            state.transition(100,lambda h:h>1,80)
