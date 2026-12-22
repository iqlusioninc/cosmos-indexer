import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from storage import run
from writer_backup import save, recover


class WriterBackup(unittest.TestCase):
    def test_seeded_writer_backup_resumes_exactly_and_rejects_tampering(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            binary = "target/debug/cosmos-origin"
            edge = "target/debug/cosmos-edge"
            secret, public = root / "private.key", root / "public.pem"
            subprocess.run(["openssl", "genpkey", "-algorithm", "ed25519", "-out", secret], check=True)
            subprocess.run(["openssl", "pkey", "-in", secret, "-pubout", "-out", public], check=True)
            db, archive, registry = root / "writer", root / "archive", root / "registry.json"
            chains = json.loads(Path("examples/registry.json").read_bytes())
            for chain in chains["chains"]:
                chain["enabled"] = chain["id"] == 1
            registry.write_text(json.dumps(chains))
            data = Path("examples/blocks.jsonl").read_bytes().splitlines(keepends=True)
            seal = dict(complete_chain=1, chunks=1, sha256=hashlib.sha256(data[0]).hexdigest())
            subprocess.run([binary, "seed", registry, db, archive],
                           input=data[0] + json.dumps(seal).encode(), check=True)
            original = [binary, registry, db, archive]
            subprocess.check_output(original, input=data[1])
            audit = root / "active"
            audit.mkdir()
            (audit / "chain-1-1.json").write_bytes(b'{}')
            (archive / "receipts.key").write_bytes(b"never copy")
            (archive / "history").mkdir(exist_ok=True)
            page = archive / "history" / ("a" * 64 + ".pb.zst")
            page.write_bytes(b"sealed")
            backup = root / "backup"
            result = save(binary, db, archive, registry, audit, "test-epoch", secret, backup)
            self.assertEqual((result["writer"]["seq"], result["writer"]["raw_seq"]), (2, 1))
            self.assertFalse((backup / "archive/receipts.key").exists())
            with self.assertRaisesRegex(ValueError, "epoch"):
                recover(backup, root / "new", "another-epoch", public)
            restored = root / "new"
            recover(backup, restored, "test-epoch", public)
            self.assertEqual((restored / "archive/history" / page.name).read_bytes(), b"sealed")
            self.assertTrue((restored / "active/chain-1-1.json").is_file())
            recovered = [binary, restored / "registry.json", restored / "origin", restored / "archive"]
            self.assertEqual(subprocess.check_output(original, input=data[2]),
                             subprocess.check_output(recovered, input=data[2]))
            with self.assertRaisesRegex(ValueError, "fresh"):
                recover(backup, restored, "test-epoch", public)
            (backup / "origin/data.mdb").write_bytes(b"corrupted")
            with self.assertRaisesRegex(ValueError, "digest"):
                recover(backup, root / "bad", "test-epoch", public)
            self.assertFalse((root / "bad").exists())
            seq, digest = run(edge, db, "snapshot", root / "public.zst").split()
            run(edge, root / "reader", "restore", root / "public.zst", digest, seq)
            with self.assertRaises(subprocess.CalledProcessError):
                save(binary, root / "reader", archive, registry, None, "test-epoch", secret, root / "wrong")
            self.assertFalse((root / "wrong").exists())
