import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from replica import recover
from storage import (Directory, MANIFEST, SizedWriter, canonical, map_bytes, max_index, publish,
                     restore, run, signature, upload_archive)


class Checkpoints(unittest.TestCase):
    @patch.dict(os.environ, EDGE_BINARY="target/debug/cosmos-edge")
    def test_republish_identical_payload_with_distinct_zstd_frames(self):
        with tempfile.TemporaryDirectory() as d:
            store = Directory(Path(d)/"blobs")
            src = Path(d)/"payload"
            raw = b"one page"
            key = "history/"+hashlib.sha256(raw).hexdigest()+".pb.zst"
            # Single-segment frame with one raw block, optionally followed
            # by an empty final block to encode the same bytes differently.
            prefix = bytes.fromhex("28b52ffd20")+bytes([len(raw)])
            def frame(final):
                return prefix+((len(raw)<<3)|final).to_bytes(3,"little")+raw
            src.write_bytes(frame(1))
            store.put(key,src,"")
            src.write_bytes(frame(0)+bytes([1,0,0]))
            store.put(key,src,"")
            self.assertEqual((store.path/key).read_bytes(),frame(1))
            src.write_bytes(frame(1)[:-1]+b"!")
            with self.assertRaisesRegex(ValueError,"immutable"):
                store.put(key,src,"")
            self.assertEqual((store.path/key).read_bytes(),frame(1))

    def test_map_and_checkpoint_limits_agree(self):
        binary = "target/debug/cosmos-edge"
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ):
            db = Path(tmp) / "db"
            for value in ["", "0", "63", "513", "x", "064", " 96", "+64", "９６"]:
                os.environ["EDGE_MAP_GIB"] = value
                with self.assertRaisesRegex(ValueError, "EDGE_MAP_GIB"):
                    restore(None, binary, db, "BLOCKS", None)
                status = subprocess.run([binary, "inspect"], env=dict(os.environ, EDGE_DB=str(db)),
                                        capture_output=True)
                self.assertNotEqual(status.returncode, 0)
                self.assertIn(b"EDGE_MAP_GIB", status.stderr)
                self.assertFalse(db.exists())
            del os.environ["EDGE_MAP_GIB"]
            self.assertEqual(map_bytes(), 64 << 30)
            for gib in (64, 96, 128, 512):
                os.environ["EDGE_MAP_GIB"] = str(gib)
                report = json.loads(run(binary, db, "inspect"))
                self.assertEqual(map_bytes(), gib << 30)
                self.assertEqual(report["lmdb_map_bytes"], map_bytes())
                self.assertLess(report["lmdb_file_bytes"], 1 << 20)
                self.assertEqual(max_index(), gib * 128 * 40 + 17)

    def test_stream_enforces_exact_byte_count_and_short_writes(self):
        out = io.BytesIO()
        sink = SizedWriter(out, 3)
        sink.write(b"a")
        with self.assertRaisesRegex(ValueError, "incomplete"):
            sink.finish()
        with self.assertRaisesRegex(ValueError, "oversized"):
            sink.write(b"xyz")
        sink.write(b"bc")
        sink.finish()
        self.assertEqual(out.getvalue(), b"abc")
        class ShortWriter:
            def write(self, data):
                return len(data) - 1
        with self.assertRaisesRegex(ValueError, "short checkpoint"):
            SizedWriter(ShortWriter(), 4).write(b"test")

    def test_authenticated_stream_failure_and_legacy_fallback(self):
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
            obj = store.path / "v2/checkpoints" / (payload["sha256"] + ".lmdb.zst")
            idx = obj.with_name(payload["index_sha256"] + ".idx")
            good = idx.read_bytes()
            idx.write_bytes(bytes(len(good)))
            with self.assertRaisesRegex(ValueError, "bad index digest"):
                restore(store, binary, boot, "BLOCKS", public)
            self.assertFalse(boot.exists())
            idx.write_bytes(good)
            good = obj.read_bytes()
            obj.write_bytes(bytes(len(good)))
            with self.assertRaises(subprocess.CalledProcessError):
                restore(store, binary, boot, "BLOCKS", public)
            self.assertFalse(boot.exists())
            obj.write_bytes(good)
            idx.unlink()
            with self.assertRaises(FileNotFoundError):
                restore(store, binary, boot, "BLOCKS", public)
            self.assertFalse(boot.exists())
            del payload["index_sha256"]
            (store.path / MANIFEST).write_bytes(canonical(dict(payload=payload, signature=signature(payload, secret))))
            self.assertEqual(restore(store, binary, boot, "BLOCKS", public), payload)
            self.assertEqual(json.loads(run(binary, boot, "inspect"))["seq"], 1)

    @patch.dict(os.environ, EDGE_MAP_GIB="128")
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
