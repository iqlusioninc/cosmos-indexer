import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from address import encode
from proofs import b64
from self_relay import plan_relay


class WalletRelay(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.out = Path(self.temp.name) / "prepared"
        self.journey = dict(source_id=1, sequence="17", channel="channel-141",
                            packet=dict(height="200", hash="aa"*32),
                            ack=dict(height="301", hash="bb"*32))
        self.p = dict(source_channel="channel-141", destination_channel="channel-0",
                      source_port="transfer", destination_port="transfer", sequence="17")

    def plan(self, mode, **changes):
        signer = encode("osmo" if mode == "recv" else "cosmos", bytes(20))
        plan_relay(mode, dict(self.journey, **changes), signer, "125uosmo", 200000, self.out)

    @patch("self_relay.packet.prepare")
    @patch("self_relay.events.extract")
    def test_wallet_to_offline_transaction(self, extract, prepare):
        extract.side_effect = [self.p, b64(b"ack")]
        prepare.return_value = dict(network="cosmoshub-4", chain_id=1,
                                    message={"@type":"/ibc.core.channel.v1.MsgAcknowledgement"})
        self.plan("ack")
        self.assertEqual(extract.call_count, 2)
        self.assertEqual(extract.call_args_list[1].args[0]["network"], "osmosis-1")
        self.assertEqual(prepare.call_args.args[-1], b64(b"ack"))
        plan = json.loads((self.out/"plan.json").read_bytes())
        unsigned = json.loads((self.out/"unsigned.json").read_bytes())
        self.assertEqual(unsigned["signatures"], [])
        self.assertEqual(unsigned["body"]["messages"], [plan["message"]])
        self.assertEqual(plan["fee"], dict(amount="125", denom="uosmo", gas_limit="200000"))
        self.assertEqual(self.out.stat().st_mode & 0o777, 0o700)
        with self.assertRaisesRegex(ValueError,"fresh"):
            self.plan("ack")

    @patch("self_relay.events.extract")
    def test_never_accepts_user_endpoints_from_wallet(self, extract):
        for fields in [dict(rpc="https://example.org"),dict(source_id=True),
                       dict(sequence="017"),dict(channel="channel-99"),
                       dict(packet=dict(height="1",hash="broken"))]:
            with self.assertRaises(ValueError):
                self.plan("recv", **fields)
        with self.assertRaises(ValueError):
            self.plan("ack", ack=None)
        extract.assert_not_called()
        self.assertFalse(self.out.exists())

    @patch("self_relay.packet.prepare", side_effect=ValueError("bad proof"))
    @patch("self_relay.events.extract")
    def test_failure_leaves_no_plan(self, extract, prepare):
        extract.return_value = self.p
        with self.assertRaisesRegex(ValueError,"bad proof"):
            self.plan("timeout")
        self.assertFalse(self.out.exists())
        self.assertIsNone(prepare.call_args.args[-1])
        with self.assertRaisesRegex(ValueError,"mismatch"):
            self.plan("recv", sequence="18")
        self.assertFalse(self.out.exists())
