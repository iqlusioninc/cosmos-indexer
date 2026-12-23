import json
import os
from pathlib import Path
from subprocess import CompletedProcess, TimeoutExpired
import tempfile
import unittest
from unittest.mock import patch

import audit_networks as audit


class PublicSamples(unittest.TestCase):
    def test_targets_bind_stable_ids_independently_of_order(self):
        targets=audit.directory()
        self.assertEqual(len(targets),28)
        self.assertEqual(targets[1]["rpc"],"https://rpc.cosmos.directory/cosmoshub")
        self.assertTrue(set(targets).isdisjoint({8,21,23}))
        self.assertEqual(targets[31]["rpc"],"https://rpc.cosmos.directory/seda")
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)
            (path/"chains.json").write_text('{"chains":[{"id":2}]}')
            for name in ("..","user:key@example.org","network/foo","x?y",""):
                (path/"provenance.json").write_text(json.dumps({"chains":[{"name":name,"id":2}]}))
                with self.assertRaises(ValueError):
                    audit.directory(path)

    @patch("audit_networks.subprocess.run")
    def test_no_endpoint_or_identity_leaks(self,run):
        run.return_value=CompletedProcess([],1,b"",b"wallet and bank disagree at height 14 secret")
        with patch.dict(os.environ,{"SOURCE_GRPC":"private", "COMET_BASE64_EVENTS":"1"}):
            result=audit.sample("source",audit.CONFIG,1,audit.directory()[1])
        self.assertEqual(result,{"chain_id":1,"status":"balance_mismatch"})
        for key in ("SOURCE_GRPC","COMET_BASE64_EVENTS"):
            self.assertNotIn(key,run.call_args.kwargs["env"])
        run.side_effect=TimeoutExpired("source",10)
        self.assertEqual(audit.sample("source",audit.CONFIG,1,audit.directory()[1])["status"],"timeout")

    @patch("audit_networks.subprocess.run")
    def test_empty_blocks_and_mismatched_counts_are_not_parity(self,run):
        fields=dict.fromkeys(audit.COUNTS,0)
        fields.update(chain_id=1,height=42,extra="private")
        run.return_value=CompletedProcess([],0,json.dumps(fields),b"")
        endpoint={"rpc":"https://node.example","height":42,"grpc":"https://grpc.example"}
        report=audit.sample("source",audit.CONFIG,1,endpoint)
        self.assertEqual(report["status"],"no_bank_events")
        self.assertNotIn("extra",report)
        self.assertEqual(run.call_args.args[0][-1],"42")
        self.assertEqual(run.call_args.kwargs["env"]["SOURCE_GRPC"],endpoint["grpc"])
        fields["bank_keys_seen"]=2
        run.return_value=CompletedProcess([],0,json.dumps(fields),b"")
        with self.assertRaises(ValueError):
            audit.sample("source",audit.CONFIG,1,endpoint)
        fields.update(bank_keys_sampled=2,balance_comparisons=4)
        run.return_value=CompletedProcess([],0,json.dumps(fields),b"")
        self.assertEqual(audit.sample("source",audit.CONFIG,1,endpoint)["status"],"matched")
        fields.update(selection="holders")
        run.return_value=CompletedProcess([],0,json.dumps(fields),b"")
        with self.assertRaises(ValueError):
            audit.sample("source",audit.CONFIG,1,endpoint)
        endpoint["height"]="holders"
        self.assertEqual(audit.sample("source",audit.CONFIG,1,endpoint)["status"],"matched_holders")
        self.assertEqual(audit.classify("wallet replay failed: holder and bank disagree"),"balance_mismatch")
