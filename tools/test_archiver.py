import concurrent.futures
from pathlib import Path
import tempfile
from threading import Barrier, Event, Lock
import time
import unittest
from unittest.mock import patch

from storage import Directory, follow_archive, identity, receipt_path, upload_archive


class ArchiveBacklog(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "spool"
        self.store = Directory(Path(tmp.name) / "cdn")
        for directory in ("history", "denoms", "proofs"):
            (self.root / directory).mkdir(parents=True)
        self.put = self.store.put

    def history(self, number):
        file = self.root / "history" / f"{number:064x}.pb.zst"
        file.write_bytes(str(number).encode())
        return file

    def test_history_concurrency_and_retry_do_not_lose_files(self):
        paths = [self.history(i) for i in range(15)]
        group, lock, calls = Barrier(3, timeout=5), Lock(), []

        def outage(key, file, cache):
            with lock:
                calls.append(key)
                n = len(calls)
            if n <= 3:
                group.wait()
            if n == 2:
                raise OSError("unavailable")
            self.put(key, file, cache)

        self.store.put = outage
        with self.assertRaisesRegex(OSError, "unavailable"):
            upload_archive(self.store, self.root, True, workers=3)
        self.assertTrue(3 <= len(calls) <= 6)
        remaining = 0
        for file in paths:
            uploaded = self.store.path / "history" / file.name
            self.assertNotEqual(file.exists(), uploaded.exists())
            remaining += int(file.exists())
        self.store.put = self.put
        self.assertEqual(upload_archive(self.store, self.root, True, workers=3), remaining)
        for n, file in enumerate(paths):
            self.assertFalse(file.exists())
            self.assertEqual((self.store.path / "history" / file.name).read_bytes(), str(n).encode())

    def test_dictionary_publication_is_independent_of_history(self):
        self.history(1)
        uploading, release, stop = Event(), Event(), Event()

        def put(key, file, cache):
            if key.startswith("history/"):
                uploading.set()
                if not release.wait(6):
                    raise TimeoutError("test history upload blocked")
            self.put(key, file, cache)

        self.store.put = put
        with concurrent.futures.ThreadPoolExecutor(1) as executor:
            result = executor.submit(follow_archive, self.store, self.root, workers=2, stop=stop)
            try:
                self.assertTrue(uploading.wait(3))
                # Like archive::immutable, publish only after closing the
                # fully written file. A watcher must reject in-place edits.
                pending = self.root / "denoms/.pending"
                pending.write_bytes(b"verified metadata")
                pending.rename(self.root / "denoms/v1.pb")
                receipt = receipt_path(self.store, self.root) / "denoms/v1.pb"
                end = time.monotonic() + 3
                while not receipt.is_file() and time.monotonic() < end:
                    time.sleep(.01)
                self.assertTrue(receipt.is_file())
                self.assertEqual((self.store.path / "denoms/v1.pb").read_bytes(), b"verified metadata")
                self.assertFalse(release.is_set())
            finally:
                release.set()
                stop.set()
                result.result(timeout=5)

    def test_recheck_observes_an_atomic_add_with_an_identical_directory_stamp(self):
        directory = self.root / "denoms"
        observed, stop = Event(), Event()
        original = identity(directory)

        def stamp(file):
            return original if file == directory else identity(file)

        def drain(*args, **kwargs):
            count = upload_archive(*args, **kwargs)
            if args[3] == {"denoms"}:
                if not observed.is_set():
                    pending = self.root / ".pending"
                    pending.write_bytes(b"new")
                    pending.rename(directory / "v1.pb")
                    observed.set()
                elif count == 1:
                    stop.set()
            return count

        with patch("storage.identity", side_effect=stamp), patch("storage.upload_archive", side_effect=drain):
            with concurrent.futures.ThreadPoolExecutor(1) as pool:
                result = pool.submit(follow_archive, self.store, self.root, stop=stop)
                try:
                    self.assertTrue(stop.wait(3))
                finally:
                    stop.set()
                    result.result(timeout=5)
        self.assertEqual((self.store.path / "denoms/v1.pb").read_bytes(), b"new")

    def test_receipts_are_cached_only_while_both_files_are_unchanged(self):
        meta = self.root / "denoms/v1.pb"
        meta.write_bytes(b"one")
        checked = {}
        def drain():
            return upload_archive(self.store, self.root, True, validated=checked)
        self.assertEqual(drain(), 1)
        with patch("storage.hashlib.file_digest", side_effect=AssertionError("rehash")):
            self.assertEqual(drain(), 0)
        receipt = receipt_path(self.store, self.root) / "denoms/v1.pb"
        receipt.unlink()
        self.assertEqual(drain(), 1)
        meta.write_bytes(b"different")
        with self.assertRaisesRegex(ValueError, "immutable archive"):
            drain()

    def test_replaced_page_survives_and_symlinks_never_publish(self):
        file = self.history(1)
        hidden = self.root / "hidden"
        hidden.write_bytes(b"private")
        (file.parent / ("a" * 64 + ".pb.zst")).symlink_to(hidden)

        def change(key, src, cache):
            self.put(key, src, cache)
            src.unlink()
            src.write_bytes(b"other")

        self.store.put = change
        with self.assertRaisesRegex(ValueError, "replaced"):
            upload_archive(self.store, self.root, True)
        self.assertEqual(file.read_bytes(), b"other")
        self.assertEqual(list((self.store.path / "history").iterdir()), [self.store.path / "history" / file.name])
        with self.assertRaisesRegex(ValueError, "separate"):
            upload_archive(Directory(self.root), self.root, True)
        for n in (0,17):
            with self.assertRaises(ValueError):
                upload_archive(self.store, self.root, workers=n)
