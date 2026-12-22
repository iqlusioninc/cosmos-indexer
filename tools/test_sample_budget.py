from dataclasses import replace
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from sample_budget import archive_size, checkpoint_size, observe
from soak import metrics


BODY = """cosmos_edge_ready 1
cosmos_edge_applied_seq 10
cosmos_edge_commits_total 10
cosmos_edge_lag_frames 0
cosmos_edge_heartbeat_age_ms 2000
cosmos_edge_sync_total 100
cosmos_edge_future_observations_total 0
cosmos_edge_height{chain="1"} 10
cosmos_edge_block_timestamp_ms{chain="1"} 10000
cosmos_edge_height{chain="2"} 7
cosmos_edge_block_timestamp_ms{chain="2"} 500
cosmos_edge_started_timestamp_ms 1
cosmos_edge_summaries_total 17
cosmos_edge_frame_bytes_total 8000
cosmos_edge_sync_bytes_total 125
cosmos_edge_stream_opens_total 100
cosmos_edge_lmdb_file_bytes 12345
cosmos_edge_lmdb_map_bytes 68719476736"""


class EstimateFromUsage(unittest.TestCase):
    def setUp(self):
        self.start = metrics(BODY, 10001, {1}, 1000)
        self.end = replace(self.start, seq=17, commits=17, syncs=500, heights={1:17},
                           usage=dict(self.start.usage, summaries_total=2017, frame_bytes_total=808000,
                                      sync_bytes_total=240125, stream_opens_total=175))

    def test_apply_window_to_a_price_file(self):
        inputs, stats = observe(self.start, self.end, 10, sync_overhead_bytes=400)
        self.assertEqual(inputs, {"framesKBps":80, "summaries":200, "syncKB":1})
        self.assertEqual((stats["mean_sync_body_bytes"], stats["stream_opens"]), (600, 75))
        with tempfile.TemporaryDirectory() as tmp:
            rates, counts = Path(tmp) / "rates", Path(tmp) / "counts"
            rates.write_text('{"edge":42,"summaries":0}')
            counts.write_text(json.dumps(inputs))
            result = json.loads(subprocess.check_output(["node", "tools/cost.mjs", "launch", "base", rates, counts]))
            self.assertEqual(result["inputs"]["summaries"], 200)
            self.assertEqual(result["costs"]["Regional readers"], 168)
            self.assertEqual(result["historyGB"], 311.04)
            self.assertEqual(result["monthlyFramesGB"], 829.44)

    def test_no_sampling_during_outages_gaps_or_restarts(self):
        for change in [dict(seq=18), dict(heights={1:10}), dict(syncs=5), dict(usage={})]:
            with self.assertRaises(ValueError):
                observe(self.start, replace(self.end, **change), 10)
        for key in ("started_timestamp_ms","frame_bytes_total","summaries_total","sync_bytes_total"):
            end = replace(self.end, usage={**self.end.usage,key:0})
            with self.assertRaises(ValueError):
                observe(self.start, end, 10)
        with self.assertRaisesRegex(ValueError, "stale height"):
            metrics(BODY, 10001, {1,2}, 1000)

    def test_insufficient_counts_do_not_override_an_existing_budget(self):
        inputs, _ = observe(self.start, self.end, 10, min_summaries=3000, min_syncs=401, sync_overhead_bytes=0)
        self.assertEqual(inputs, {"framesKBps":80})
        self.assertNotIn("syncKB", observe(self.start, self.end, 10)[0])

    def test_sample_only_compressed_public_history_and_recent_signed_size(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "private").write_bytes(bytes(123))
            (root / ("1"*64 + ".pb.zst")).symlink_to(root / "private")
            with self.assertRaises(ValueError):
                archive_size(root)
            (root / ("2"*64 + ".pb.zst")).write_bytes(bytes(2000))
            (root / ("3"*64 + ".pb.zst")).write_bytes(bytes(3000))
            self.assertEqual(archive_size(root), (2, 50))
            data = dict(size=1500000000, snapshot_seq=9, created=100)
            with patch("sample_budget.verify_identity", return_value=data) as verify, patch("sample_budget.time.time", return_value=200):
                self.assertEqual(checkpoint_size(root / "manifest","pin","epoch",9), 1.5)
                verify.assert_called_once_with(root / "manifest", "epoch", "pin")
                with self.assertRaises(ValueError):
                    checkpoint_size(root / "manifest","pin","epoch",8)
                data["created"] = -50000
                with self.assertRaisesRegex(ValueError, "stale"):
                    checkpoint_size(root / "manifest","pin","epoch",10)
