import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from address import encode,decode
from seed import convert,decimal
from storage import run


class Seed(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path=Path(tmp.name)
        self.config=json.loads(Path("examples/registry.json").read_bytes())
        for c in self.config["chains"]:
            c["enabled"]=c["id"] in [1,5]
        self.owner=encode("cosmos",bytes([17]*20))
        self.validator=encode("cosmosvaloper",bytes([19]*20))
        self.tip=dict(network="hub-demo",chain_id=1,height=100,time_ms=1800000000000,hash="ab"*32)
        self.export={
            "chain_id":"hub-demo","initial_height":"101",
            "app_state":{
                "bank":{"balances":[{"address":self.owner,"coins":[{"denom":"uatom","amount":"200"}]}]},
                "staking":{"validators":[dict(operator_address=self.validator,tokens="2000",delegator_shares="2000",
                                             commission={"commission_rates":{"rate":"0.02"}})],
                           "delegations":[dict(delegator_address=self.owner,validator_address=self.validator,shares="100")]},
                "distribution":{
                    "validator_historical_rewards":[dict(validator_address=self.validator,period="1",
                        rewards=dict(cumulative_reward_ratio=[dict(denom="uatom",amount="0.1")],reference_count=2))],
                    "validator_current_rewards":[dict(validator_address=self.validator,rewards={
                        "period":"2","rewards":[dict(denom="uatom",amount="200.0")]})],
                    "delegator_starting_infos":[dict(validator_address=self.validator,delegator_address=self.owner,
                                                     starting_info=dict(stake="100",previous_period="1",height="8"))],
                }
            }
        }

    def test_end_to_end_chunked_sdk_and_fallback_seed(self):
        sdk=self.path/"sdk.json"
        sdk.write_text(json.dumps(self.export))
        out=io.BytesIO()
        convert(self.config["chains"][0],self.tip,sdk,"sdk",out,chunk=1)
        self.export["chain_id"]="legacy-demo"
        self.export["app_state"]["bank"]["balances"][0]={
            "address":encode("legacy",bytes([17]*20)),
            "coins":[dict(denom="ucoin",amount="37"),dict(denom="ucoin2",amount="88")]}
        sdk.write_text(json.dumps(self.export))
        convert(self.config["chains"][4],dict(self.tip,network="legacy-demo",chain_id=5),sdk,"sdk",out,chunk=1)
        config=self.path/"registry.json"
        config.write_text(json.dumps(self.config))
        db=self.path/"origin"
        archive=self.path/"archive"
        cmd=["target/debug/cosmos-origin","seed",config,db,archive]
        bad=subprocess.run(cmd,input=out.getvalue().replace(b'"height":100',b'"height":101'),capture_output=True)
        self.assertNotEqual(bad.returncode,0)
        self.assertIn(b"seed digest",bad.stderr)
        self.assertFalse(db.exists())
        subprocess.run(cmd,input=out.getvalue(),check=True)
        edge="target/debug/cosmos-edge"
        key=list(bytes.fromhex(run(edge,db,"key","118","11"*20)))
        response=json.loads(subprocess.check_output([edge,"query"],input=json.dumps(dict(addr_keys=[key])),
            text=True,env=dict(os.environ,EDGE_DB=str(db))))
        self.assertEqual(response["global_seq"],1)
        hub,legacy=response["chains"]
        self.assertEqual(hub["staking"][0]["start_ratio"],"0.1")
        self.assertEqual(bytes(response["val_rates"][0]["reward_ratio"]),b"0.2")
        self.assertEqual(len(legacy["balances"]),2)
        self.assertEqual(response["denom_dict_ver"],2)
        self.assertTrue((archive/"denoms/v2.pb").exists())
        first=Path("examples/blocks.jsonl").read_text().splitlines()[0]
        frame=json.loads(subprocess.check_output(["target/debug/cosmos-origin",config,db,archive],input=first,text=True))
        self.assertEqual(frame["global_seq"],2)

    def test_comet_staking_seeds_one_bank_source_and_matches_sdk_rewards(self):
        chain=self.config["chains"][0]
        chain.update(adapter="comet",comet_staking=True)
        self.config["chains"][4]["enabled"]=False
        sdk=self.path/"sdk.json"
        sdk.write_text(json.dumps(self.export))
        out=io.BytesIO()
        convert(chain,self.tip,sdk,"sdk",out,chunk=1)
        rows=[json.loads(row) for row in out.getvalue().splitlines()]
        self.assertEqual([row["bank"] for row in rows if "bank" in row],[{self.owner:{"uatom":"200"}}])
        self.assertEqual({change["store"] for row in rows for change in row.get("changes",[])},
                         {"distribution","staking"})
        config=self.path/"registry.json"
        config.write_text(json.dumps(self.config))
        db=self.path/"seeded"
        subprocess.run(["target/debug/cosmos-origin","seed",config,db,self.path/"objects"],
                       input=out.getvalue(),check=True)
        binary="target/debug/cosmos-edge"
        key=list(bytes.fromhex(run(binary,db,"key","118","11"*20)))
        reply=json.loads(subprocess.check_output([binary,"query"],input=json.dumps(dict(addr_keys=[key])),
            text=True,env=dict(os.environ,EDGE_DB=str(db))))
        self.assertEqual(len(reply["chains"][0]["balances"]),1)
        self.assertEqual(reply["chains"][0]["staking"][0]["start_ratio"],"0.1")
        self.assertEqual(bytes(reply["val_rates"][0]["reward_ratio"]),b"0.2")

    def test_injective_export_requires_separate_exchange_and_bank_records(self):
        chain = self.config["chains"][0]
        chain.update(adapter="injective", deposit_prefix="01", coin_type=60)
        self.config["chains"][4]["enabled"] = False
        sdk = self.path/"sdk.json"
        sdk.write_text(json.dumps(self.export))
        with self.assertRaisesRegex(ValueError, "missing deposits"):
            convert(chain, self.tip, sdk, "sdk", io.BytesIO())
        deposit = dict(subaccount_id="0x"+"11"*20+"00"*11+"07", denom="uatom",
                       deposits=dict(available_balance="0.1", total_balance="2.123456789012345678"))
        self.export["app_state"]["exchange"] = dict(balances=[deposit])
        sdk.write_text(json.dumps(self.export))
        out = io.BytesIO()
        convert(chain, self.tip, sdk, "sdk", out)
        config = self.path/"registry.json"
        config.write_text(json.dumps(self.config))
        db = self.path/"db"
        subprocess.run(["target/debug/cosmos-origin", "seed", config, db, self.path/"archive"],
                       input=out.getvalue(), check=True)
        edge = "target/debug/cosmos-edge"
        key = list(bytes.fromhex(run(edge, db, "key", "60", "11"*20)))
        response = json.loads(subprocess.check_output([edge, "query"], input=json.dumps(dict(addr_keys=[key])),
                              text=True, env=dict(os.environ, EDGE_DB=str(db))))
        row, = response["chains"]
        position, = row["subaccounts"]
        self.assertEqual(int.from_bytes(position["nonce"]), 7)
        self.assertEqual(int.from_bytes(position["available"]), 10**17)
        self.assertEqual(int.from_bytes(position["total"]), 2123456789012345678)
        self.assertEqual(position["scale"], 18)
        self.assertEqual(int.from_bytes(row["balances"][0]["amount"]), 200)

    def test_dydx_export_to_replica_includes_negative_margin(self):
        chain = self.config["chains"][0]
        chain.update(adapter="dydx", assets={"0":"uusdc"})
        self.config["chains"][4]["enabled"] = False
        sdk = self.path/"sdk.json"
        sdk.write_bytes(json.dumps(self.export).encode())
        with self.assertRaisesRegex(ValueError, "missing subaccounts"):
            convert(chain, self.tip, sdk, "sdk", io.BytesIO())
        sub = dict(id=dict(owner=self.owner, number=7),
                   asset_positions=[dict(asset_id=0, quantums="-18446744073709551617")])
        self.export["app_state"]["subaccounts"] = {"subaccounts":[sub]}
        sdk.write_text(json.dumps(self.export))
        payload = io.BytesIO()
        convert(chain, self.tip, sdk, "sdk", payload)
        config = self.path/"registry.json"
        config.write_text(json.dumps(self.config))
        db = self.path/"db"
        subprocess.run(["target/debug/cosmos-origin", "seed", config, db, self.path/"archive"],
                       input=payload.getvalue(), check=True)
        edge = "target/debug/cosmos-edge"
        key = list(bytes.fromhex(run(edge, db, "key", "118", "11"*20)))
        response = json.loads(subprocess.check_output([edge, "query"], input=json.dumps(dict(addr_keys=[key])),
                              text=True, env=dict(os.environ, EDGE_DB=str(db))))
        position, = response["chains"][0]["subaccounts"]
        self.assertTrue(position["negative"])
        self.assertEqual(int.from_bytes(position["nonce"]), 7)
        self.assertEqual(int.from_bytes(position["total"]), 2**64 + 1)
        sub["asset_positions"][0]["asset_id"] = 13
        sdk.write_text(json.dumps(self.export))
        with self.assertRaisesRegex(ValueError, "unknown dYdX"):
            convert(chain, self.tip, sdk, "sdk", io.BytesIO())

    def test_export_height_and_decimal_precision(self):
        sdk=self.path/"sdk.json"
        sdk.write_text(json.dumps(self.export))
        with self.assertRaisesRegex(ValueError,"height"):
            convert(self.config["chains"][0],dict(self.tip,height=99),sdk,"sdk",io.BytesIO())
        self.assertEqual(decimal("0.012345678912345678"),"12345678912345678")
        with self.assertRaises(ValueError):
            decimal("1.1234567891234567890")
        for length in (20,32):
            raw=bytes(range(length))
            self.assertEqual(decode(encode("cosmos",raw),"cosmos"),raw)
