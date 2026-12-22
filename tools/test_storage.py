import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from replica import recover
from storage import Directory, MANIFEST, publish, restore, run, upload_archive


class Checkpoints(unittest.TestCase):
    def test_signed_restore_and_tail(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            secret, public = root / "private", root / "public"
            subprocess.run(["openssl", "genpkey", "-algorithm", "ed25519", "-out", secret], check=True)
            subprocess.run(["openssl", "pkey", "-in", secret, "-pubout", "-out", public], check=True)
            binary = "target/debug/cosmos-edge"
            db, boot, frame = root / "db", root / "cold", root / "frame.jsonl"
            store = Directory(root / "objects")
            frame.write_text('{"global_seq":1,"chain_id":1,"height":4}\n')
            run(binary, db, "replay", frame)
            payload = publish(store, binary, db, "BLOCKS", secret)
            self.assertEqual(restore(store, binary, boot, "BLOCKS", public), payload)
            frame.write_text('{"global_seq":2,"chain_id":1,"height":5}\n')
            self.assertEqual(run(binary, boot, "replay", frame), "2")
            with self.assertRaisesRegex(ValueError,"identity mismatch"):
                recover(store,binary,boot,"ANOTHER-EPOCH",public,1,4)
            marker=boot/".edge-checkpoint.json"
            local=marker.read_bytes()
            forged=json.loads(local)
            forged["payload"]["stream"]="ANOTHER-EPOCH"
            marker.write_text(json.dumps(forged))
            with self.assertRaisesRegex(ValueError,"signature"):
                recover(store,binary,boot,"ANOTHER-EPOCH",public,1,4)
            marker.unlink()
            with self.assertRaisesRegex(ValueError,"identity missing"):
                recover(store,binary,boot,"BLOCKS",public,1,4)
            marker.write_bytes(local)
            with self.assertRaises(ValueError):
                restore(store, binary, root / "old", "BLOCKS", public, minimum=2)
            self.assertEqual(recover(store,binary,boot,"BLOCKS",public,3,4),2)
            with self.assertRaises(ValueError):
                recover(store,binary,boot,"BLOCKS",public,4,4)
            self.assertEqual(json.loads(run(binary,boot,"inspect"))["seq"],2)
            run(binary,db,"replay",frame)
            frame.write_text('{"global_seq":3,"chain_id":1,"height":6}\n')
            run(binary,db,"replay",frame)
            publish(store,binary,db,"BLOCKS",secret)
            self.assertEqual(recover(store,binary,boot,"BLOCKS",public,4,5),3)
            self.assertTrue(any(root.glob("cold.previous-2-*")))
            damaged = root / "damaged"
            damaged.mkdir()
            (damaged / "data.mdb").write_bytes(b"broken")
            self.assertEqual(recover(store,binary,damaged,"BLOCKS",public,4,5),3)
            old = next(root.glob("damaged.previous-0-*"))
            self.assertEqual((old / "data.mdb").read_bytes(),b"broken")
            self.assertEqual(json.loads(run(binary,damaged,"inspect"))["seq"],3)
            manifest = store.path / MANIFEST
            signed = json.loads(manifest.read_bytes())
            signed["payload"]["snapshot_seq"] += 1
            manifest.write_text(json.dumps(signed))
            with self.assertRaisesRegex(ValueError, "signature"):
                restore(store, binary, root / "forged", "BLOCKS", public)
            self.assertFalse((root / "forged").exists())

    def test_public_allowlist_and_immutability(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "denoms").mkdir()
            (root / "denoms/private.key").write_bytes(b"example")
            path = root / "denoms/v1.pb"
            path.write_bytes(b"one")
            store = Directory(root / "out")
            self.assertEqual(upload_archive(store, root), 1)
            self.assertEqual(upload_archive(store, root), 1)
            path.write_bytes(b"two")
            with self.assertRaises(ValueError):
                upload_archive(store, root)

    def test_spool_journals_only_successful_uploads_for_this_destination(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "denoms").mkdir()
            (root / "history").mkdir()
            (root / "proofs").symlink_to(root / "history", target_is_directory=True)
            (root / "history" / ("a"*64 + ".json")).write_bytes(b"private")
            history = root / "history" / ("a"*64 + ".pb.zst")
            history.write_bytes(b"batch")
            path = root / "denoms/v1.pb"
            path.write_bytes(b"one")
            store = Directory(root / "out")
            saved = store.put
            def fail(*args):
                raise OSError("offline")
            store.put = fail
            with self.assertRaises(OSError):
                upload_archive(store, root, spool=True)
            self.assertTrue(history.exists())
            store.put = saved
            self.assertEqual(upload_archive(store, root, spool=True), 2)
            self.assertFalse(history.exists())
            self.assertFalse((store.path / "proofs").exists())
            self.assertEqual(upload_archive(store, root, spool=True), 0)
            self.assertEqual(upload_archive(Directory(root / "other"), root, spool=True), 1)
            path.write_bytes(b"two")
            with self.assertRaisesRegex(ValueError, "immutable"):
                upload_archive(store, root, spool=True)
