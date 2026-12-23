import json
from pathlib import Path
import tempfile
import tomllib
import unittest

from node import stage

APP = '''pruning = "default"
pruning-keep-recent = "0"
pruning-interval = "0"
minimum-gas-prices = "0.01uatom"
[api]
address = "tcp://0.0.0.0:1317"
enable = false
[grpc]
enable = true
address = "0.0.0.0:9090"
[streaming.abci]
plugin = ""
keys = []
stop-node-on-err = false
'''
COMET = '''[rpc]
laddr = "tcp://0.0.0.0:26657"
unsafe = true
[p2p]
laddr = "tcp://0.0.0.0:26656"
persistent_peers = "keep"
[tx_index]
indexer = "kv"
'''


class Setup(unittest.TestCase):
    def test_stage_preserves_unrelated_settings_and_refuses_other_genesis(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/"app.toml").write_text(APP)
            (root/"config.toml").write_text(COMET)
            (root/"genesis.json").write_text('{"chain_id":"injective-demo"}')
            out=root/"new"
            registry=json.loads(Path("examples/registry.json").read_text())
            with self.assertRaisesRegex(ValueError,"genesis"):
                stage(registry["chains"][0],root,out,100)
            stage(registry["chains"][3],root,out,100)
            app=tomllib.loads((out/"app.toml").read_text())
            self.assertEqual(app["pruning-keep-recent"],"100")
            self.assertEqual(app["minimum-gas-prices"],"0.01uatom")
            self.assertEqual(app["streaming"]["abci"]["plugin"],"abci")
            self.assertIn("exchange",app["streaming"]["abci"]["keys"])
            self.assertIn("COSMOS_SDK_ABCI=", (out/"node.env").read_text())
            self.assertIn("INDEXER_EVM_RESULTS=1", (out/"node.env").read_text())
            self.assertNotIn("INDEXER_AUTHORITY", (out/"node.env").read_text())
            scope = ["auth","authz","feegrant","withdraw"]
            auth = dict(registry["chains"][3], authority=scope)
            stage(auth,root,root/"security",100)
            settings = tomllib.loads((root/"security"/"app.toml").read_text())
            self.assertTrue({"acc","authz","distribution","feegrant"} <= set(settings["streaming"]["abci"]["keys"]))
            self.assertIn("INDEXER_AUTHORITY="+",".join(scope), (root/"security"/"node.env").read_text())
            with self.assertRaisesRegex(ValueError, "partial"):
                stage(auth,root,root/"incomplete",100,capture="comet")
            comet=tomllib.loads((out/"config.toml").read_text())
            self.assertEqual(comet["tx_index"]["indexer"],"null")
            self.assertEqual(comet["p2p"]["persistent_peers"],"keep")
            self.assertFalse(comet["rpc"]["unsafe"])
            self.assertEqual((root/"app.toml").read_text(),APP)
            with self.assertRaises(FileExistsError):
                stage(registry["chains"][3],root,out,100)
            alt = root/"fallback"
            stage(registry["chains"][3],root,alt,100,capture="comet")
            app = tomllib.loads((alt/"app.toml").read_text())
            self.assertEqual(app["streaming"]["abci"]["plugin"], "")
            self.assertNotIn("COSMOS_SDK_ABCI", (alt/"node.env").read_text())
            self.assertNotIn("INDEXER_EVM_RESULTS", (alt/"node.env").read_text())
            with self.assertRaisesRegex(ValueError, "capture method"):
                stage(dict(registry["chains"][3],adapter="dydx"),root,root/"bad",100,capture="comet")

    def test_refuse_remote_signer(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/"app.toml").write_text(APP)
            (root/"config.toml").write_text('priv_validator_laddr="tcp://127.0.0.1:2222"\n'+COMET)
            (root/"genesis.json").write_text('{"chain_id":"hub-demo"}')
            profile=json.loads(Path("examples/registry.json").read_text())["chains"][0]
            with self.assertRaisesRegex(ValueError,"remote validator signer"):
                stage(profile,root,root/"new",100)
