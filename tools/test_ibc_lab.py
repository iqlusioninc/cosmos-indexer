import base64
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import tomllib
from io import BytesIO
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import ibc_lab
from address import encode


class CommitRace(unittest.TestCase):
    def test_diagnostics_omit_application_journals_and_node_output(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/"0/data").mkdir(parents=True)
            (root/"1/witness").mkdir(parents=True)
            (root/"0/data/0001.log").write_bytes(b"\xffpanic: fixture")
            (root/"0/node.log").write_text("Error: sample address\n ERR private data\n")
            (root/"1/witness/witness.log").write_text("node ready")
            self.assertEqual(ibc_lab.diagnostic_counts(root),{"0/node.log":2,"1/witness/witness.log":0})

    def test_cli_account_output_is_unambiguous_and_errors_are_private(self):
        fixture=dict(address=encode("osmo",bytes(20)),mnemonic=" ".join(["fixture"]*24))
        row=json.dumps(fixture).encode()+b"\n"
        addr=fixture["address"]
        self.assertEqual(ibc_lab.generated_account(b"deprecated flag\n"+row,"osmo",addr),fixture)
        plain=b"Address and warning\n\n"+fixture["mnemonic"].encode()+b"\n"
        self.assertEqual(ibc_lab.generated_account(plain,"osmo",addr),fixture)
        with self.assertRaisesRegex(ValueError,"mismatched"):
            ibc_lab.generated_account(row,"osmo",encode("osmo",bytes([1]*20)))
        for invalid in (row+row,b"",b"fixture secret",b'{"mnemonic":"fixture"}'):
            with self.assertRaises(ValueError) as error:
                ibc_lab.generated_account(invalid,"osmo",addr)
            self.assertNotIn("fixture",str(error.exception))

    def test_mixed_chain_hermes_and_relay_accounts(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            chains=[ibc_lab.Local(root/name,None,Path(__file__),i,name)
                    for i,name in enumerate(["gaia","osmosis"])]
            config=tomllib.loads(ibc_lab.hermes_config(chains))["chains"]
            self.assertEqual([c["account_prefix"] for c in config],["cosmos","osmo"])
            self.assertEqual([c["gas_price"]["denom"] for c in config],["stake","uosmo"])
            self.assertEqual([c.amount(3) for c in chains],["3000000stake","3000000uosmo"])
            for i,c in enumerate(config):
                self.assertEqual(c["rpc_addr"],chains[i].nodes["rpc"])
                self.assertEqual(c["id"],chains[i].profile["network"])

    def test_browser_pipe_and_route_selector_are_independent(self):
        wallet = ibc_lab.Wallet.__new__(ibc_lab.Wallet)
        pipe=BytesIO(b'{"verified":2}\n')
        wallet.browser=SimpleNamespace(stdin=BytesIO(),stdout=pipe)
        with patch("select.select",return_value=([pipe],[],[])):
            self.assertEqual(wallet("verify"),{"verified":2})

    def test_all_ports_avoid_linux_client_range(self):
        listeners = set()
        for index in range(4):
            rpc, grpc, rest = ibc_lab.ports(index)
            listeners.update((rpc-1, rpc, grpc, rest))
        self.assertEqual(len(listeners), 16)
        self.assertTrue(all(1024 <= port < 32768 for port in listeners))

    def test_receipt_can_follow_block(self):
        node=ibc_lab.Local.__new__(ibc_lab.Local)
        node.rpc_port=26657
        block=(200,json.dumps(dict(result=dict(block=dict(data=dict(txs=[base64.b64encode(b"lab").decode()]))))))
        receipt=(200,json.dumps(dict(result=dict(height="52",txs_results=[dict(code=0)]))))
        with patch.object(node,"height",return_value=52), patch("ibc_lab.call",side_effect=[
                block,(500,b""),block,receipt]) as calls:
            self.assertEqual(node.included(hashlib.sha256(b"lab").hexdigest(),52),52)
            self.assertEqual(calls.call_count,4)
        with patch.object(node,"height",return_value=53), patch("ibc_lab.call",side_effect=[block,(500,b"")]):
            with self.assertRaisesRegex(ValueError,"missing receipt"):
                node.included(hashlib.sha256(b"lab").hexdigest(),52)
