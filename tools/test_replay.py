"""Real local binaries, LMDB, checkpoints, and one recorded state transition."""
from pathlib import Path
import json
import os
import subprocess
import tempfile
import unittest

from storage import run


class Replay(unittest.TestCase):
    def test_pipeline(self):
        edge = "target/debug/cosmos-edge"
        origin = "target/debug/cosmos-origin"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            objects, db, replica = root / "objects", root / "db", root / "replica"
            lines = Path("examples/blocks.jsonl").read_text().splitlines()
            cmd = [origin, "examples/registry.json", db, objects]
            frames = subprocess.check_output(cmd, input="\n".join(lines[:2]), text=True)
            self.assertEqual(len(frames.splitlines()), 2)
            file = root / "snapshot.zst"
            seq, digest = run(edge, db, "snapshot", file).split()
            run(edge, replica, "restore", file, digest, seq)
            # A redacted read replica cannot be used as a new origin.
            bad = subprocess.run([origin, "examples/registry.json", replica, root / "extra"],
                                 input="", capture_output=True, text=True)
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("cannot promote", bad.stderr)
            key = list(bytes.fromhex(run(edge, db, "key", "118", "11" * 20)))

            def query(known):
                q = json.dumps({"addr_keys": [key], "known_global_seq": known})
                out = subprocess.check_output([edge, "query"], text=True, input=q,
                                              env=dict(os.environ, EDGE_DB=str(replica)))
                return json.loads(out)["chains"][0]["balances"][0]["amount"]

            self.assertEqual(int.from_bytes(query(0)), 42000000)
            tail = root / "tail"
            tail.write_text(subprocess.check_output(cmd, input=lines[-1], text=True))
            self.assertEqual(run(edge, replica, "replay", tail), "3")
            self.assertEqual(int.from_bytes(query(2)), 0)
