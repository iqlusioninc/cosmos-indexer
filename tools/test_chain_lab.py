import unittest
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from address import decode
import chain_lab


class Harness(unittest.TestCase):
    def test_validator_downtime_only_in_selected_local_genesis(self):
        chain=chain_lab.Chain.__new__(chain_lab.Chain)
        chain.name,chain.bond,chain.downtime="gaia","stake",False
        with TemporaryDirectory() as tmp:
            config=Path(tmp)
            path=config/"genesis.json"
            params=dict(signed_blocks_window="100",slash_fraction_downtime="0.001")
            path.write_text(json.dumps(dict(app_state=dict(
                staking={"params":{"bond_denom":"stake"}},slashing={"params":params}))))
            chain.genesis(config)
            self.assertEqual(json.loads(path.read_bytes())["app_state"]["slashing"]["params"],params)
            chain.downtime=True
            chain.genesis(config)
            local=json.loads(path.read_bytes())["app_state"]["slashing"]["params"]
            self.assertEqual(local["signed_blocks_window"],"30")
            self.assertEqual(local["slash_fraction_downtime"],"0.010000000000000000")

    def test_dydx_waits_for_commit_and_durable_spool_at_same_height(self):
        chain = chain_lab.Chain.__new__(chain_lab.Chain)
        chain.rpc_port = 26657
        with TemporaryDirectory() as tmp:
            chain.spool = Path(tmp)
            def observe(height, digest="aa"*32):
                app = dict(last_block_height=str(height),last_block_app_hash=digest)
                with patch("chain_lab.call",return_value=(200,json.dumps({"result":{"response":app}}))):
                    return chain.committed_height()

            (chain.spool/f"{3:020d}.json").touch()
            self.assertIsNone(observe(3))
            self.assertIsNone(observe(4))
            (chain.spool/f"{4:020d}.json").touch()
            self.assertEqual(observe(4),(4,"aa"*32))
            (chain.spool/f"{5:020d}.json").touch()
            self.assertIsNone(observe(4))
            self.assertEqual(observe(5,"A"*43+"="),(5,"00"*32))
            with self.assertRaises(ValueError):
                observe(5,"0"*63)

    def test_injective_genesis_supports_large_local_multisends(self):
        chain = chain_lab.Chain.__new__(chain_lab.Chain)
        chain.name,chain.bond,chain.evm_lab = "injective","inj",Path("test.mjs")
        with TemporaryDirectory() as tmp:
            config = Path(tmp)
            path = config/"genesis.json"
            path.write_text(json.dumps(dict(consensus=dict(params=dict(block={"max_gas":"-1"})),
                app_state=dict(mint={"params":{}},staking={"params":{}},
                    evm=dict(params=dict(chain_config={"eip155_chain_id":"1776"})),
                    gov={"params":{"min_deposit":[{}],"expedited_min_deposit":[{}]}}))))
            chain.genesis(config)
            record=json.loads(path.read_bytes())
            self.assertEqual(record["consensus"]["params"]["block"]["max_gas"],"150000000")
            self.assertEqual(record["app_state"]["staking"]["params"]["bond_denom"],"inj")
            self.assertEqual(record["app_state"]["evm"]["params"]["chain_config"]["eip155_chain_id"],"31337")

    def test_gas_price_survives_multisend(self):
        chain = chain_lab.Chain.__new__(chain_lab.Chain)
        chain.fee,chain.bond,chain.network,chain.rpc_port = 500000,"stake","test",26657
        with patch.object(chain, "cli", return_value=b'{"code":0,"txhash":"AA"}') as call:
            self.assertEqual(chain.submit("validator","bank","multi-send",gas=9000000), "aa")
            args=call.call_args.args
            self.assertEqual(args[args.index("--fees")+1],"9000000stake")

    def test_fanout_uses_distinct_recipients_and_confirms_each_batch(self):
        owners = set()
        receipts = {}

        class TestChain:
            hrp = "osmo"

            @staticmethod
            def amount(count):
                return f"{count*1000000}uosmo"

            def submit(chain, *args, gas):
                self.assertEqual(args[:4], ("validator","bank","multi-send","validator"))
                self.assertEqual(len(args), 105)
                self.assertEqual(args[-1], "1000000uosmo")
                owners.update(args[4:-1])
                tx = f"test-{len(owners)}"
                receipts[tx] = args[4]
                return tx

        def confirm(tx, owner):
            self.assertEqual(owner, receipts.pop(tx))
            self.assertEqual(len(decode(owner, "osmo")), 20)
            return len(owners)

        with patch("builtins.print"):
            chain_lab.fanout(TestChain(), confirm)
        self.assertEqual(len(owners), 10500)
        self.assertEqual(receipts, {})

    def test_histogram_separates_live_window(self):
        prefix = "cosmos_edge_source_to_commit_seconds_"
        body = ("# header\nunrelated 0\n" + prefix + 'bucket{le="0.2"} 30\n' +
                prefix + 'count 40\n' + prefix + 'sum 2.3\n').encode()
        with patch("chain_lab.call", return_value=(200,body)):
            self.assertEqual(chain_lab.histogram(), {'bucket{le="0.2"}':30, "count":40, "sum":2.3})
        with patch("chain_lab.call", return_value=(200,b"unrelated 10")):
            with self.assertRaises(ValueError):
                chain_lab.histogram()
