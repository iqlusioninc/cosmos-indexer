import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
from threading import Event
import unittest
from unittest.mock import patch

from replica import recover
from storage import (Directory, MANIFEST, R2, SizedWriter, canonical, map_bytes, max_index, publish,
                     restore, run, signature, upload_archive)


class Checkpoints(unittest.TestCase):
    def fake_r2(self, get):
        from types import SimpleNamespace
        store = R2.__new__(R2)
        store.bucket = "private"
        store.stream_errors = (OSError,)
        store.client = SimpleNamespace(head_object=lambda **_:dict(ContentLength=37,ETag='"signed"'),
                                       get_object=get)
        return store

    @patch("storage.PART_BYTES",3)
    @patch("storage.time.sleep")
    def test_ordered_stream_with_slow_and_truncated_parts(self,_):
        later=Event()
        received=[]
        closed=[]
        raw=bytes(range(37))
        def get(Bucket,Key,Range,IfMatch):
            self.assertEqual((Bucket,Key,IfMatch),("private","copy",'"signed"'))
            begin,end=map(int,Range.removeprefix("bytes=").split("-"))
            self.assertTrue(end==min(36,begin+2) and begin%3==0)
            received.append(begin)
            if begin==0:
                self.assertTrue(later.wait(3))
                self.assertLess(max(received),24)
            if begin==3:
                later.set()
            part=raw[begin:end+1]
            if begin==9 and received.count(9)==1:
                part=part[:1]
            body=io.BytesIO(part)
            closed.append(body)
            return dict(ResponseMetadata=dict(HTTPStatusCode=206),Body=body,ETag=IfMatch,
                        ContentRange=f"bytes {begin}-{end}/37",ContentLength=end+1-begin)
        out=io.BytesIO()
        self.fake_r2(get).stream("copy",out,37)
        self.assertEqual(out.getvalue(),raw)
        self.assertEqual(sorted(received),sorted([*range(0,37,3),9]))
        self.assertTrue(all(b.closed for b in closed))

    @patch("storage.time.sleep")
    def test_range_download_rejects_inconsistent_headers_and_repeated_failure(self,sleep):
        for changes in [dict(ETag='"drift"'),dict(ContentLength=36),dict(ContentRange="bytes 1-37/38"),
                        dict(ResponseMetadata=dict(HTTPStatusCode=200)),dict(Body=io.BytesIO(b"short"))]:
            received=[]
            def get(**_):
                data=dict(ResponseMetadata=dict(HTTPStatusCode=206),Body=io.BytesIO(b"x"*37),
                          ETag='"signed"',ContentLength=37,ContentRange="bytes 0-36/37")
                data.update(changes)
                if "Body" in changes:
                    data["Body"]=io.BytesIO(b"short")
                received.append(data["Body"])
                return data
            out=io.BytesIO()
            with self.assertRaisesRegex((ValueError,OSError),"checkpoint range"):
                self.fake_r2(get).stream("copy",out,37)
            self.assertEqual(out.getvalue(),b"")
            self.assertTrue(all(body.closed for body in received))
            self.assertEqual(len(received),3 if "Body" in changes else 1)
        self.assertEqual(sleep.call_count,2)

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
                volume=os.statvfs(db)
                self.assertEqual(report["volume_bytes"], volume.f_blocks*volume.f_frsize)
                self.assertGreater(report["available_bytes"], 0)
                self.assertLessEqual(report["available_bytes"],report["volume_bytes"])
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
            # No payload may be installed if the operator's post-restore
            # space reserve would be violated, even with a signed index.
            with patch.dict(os.environ, {"EDGE_RESTORE_RESERVE_MIB":str(1<<38)}):
                with self.assertRaises(subprocess.CalledProcessError):
                    restore(store, binary, boot, "BLOCKS", public)
                self.assertFalse(boot.exists())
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
