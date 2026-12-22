from dataclasses import replace
import json
from pathlib import Path
import unittest

from soak import advance, metrics


class Soak(unittest.TestCase):
    def test_soak_fails_on_gap_staleness_and_restart(self):
        body = """cosmos_edge_ready 1
cosmos_edge_applied_seq 11
cosmos_edge_commits_total 4
cosmos_edge_lag_frames 1
cosmos_edge_heartbeat_age_ms 100
cosmos_edge_sync_total 1000
cosmos_edge_future_observations_total 0
cosmos_edge_height{chain="1"} 100
cosmos_edge_block_timestamp_ms{chain="1"} 9000"""
        initial = metrics(body, 10000, {1}, 5000)
        advance(initial, replace(initial, seq=20, commits=13, heights={1:104}))
        for bad in [dict(seq=20), dict(commits=0), dict(heights={1:99}), dict(syncs=1)]:
            with self.assertRaises(ValueError):
                advance(initial, replace(initial, **bad))
        for bad in [body.replace("lag_frames 1","lag_frames 15"), body.replace("} 9000","} 1"),
                    body.replace("ms 100","ms 5000"),body.replace("ready 1","ready 0")]:
            with self.assertRaises(ValueError):
                metrics(bad, 10000, {1}, 5000)

    def test_deployment_invariants(self):
        for name, size, copies in [("launch",4,1),("fleet",8,2)]:
            topology = json.loads(Path(f"deploy/cloudflare/{name}.tfvars.json.example").read_bytes())
            metros = topology["metros"]
            self.assertEqual(len(metros),size)
            self.assertTrue(all(len(m)==copies for m in metros.values()))
            self.assertEqual(len(set(sum(metros.values(), []))),size*copies)
            for order in topology["priorities"].values():
                self.assertTrue(set(order).issubset(metros))
                self.assertGreaterEqual(len(set(order)),2)
        for stream in ["OBSERVATIONS","BLOCKS"]:
            config=json.loads(Path(f"deploy/jetstream/{stream}.json").read_bytes())
            self.assertEqual(config["name"],stream)
            self.assertEqual(config["max_age"],4*3600*10**9)
            self.assertEqual(config["num_replicas"],3)
            self.assertTrue(config["deny_delete"] and config["deny_purge"])
        self.assertGreaterEqual(len(json.loads(Path("deploy/monitoring/dashboard.json").read_bytes())["panels"]),8)
