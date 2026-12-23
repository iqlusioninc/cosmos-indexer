"""No mounts or privileges are needed by the offline tests."""
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import replica


class Volatile(unittest.TestCase):
    def test_durable_default_and_fail_closed_when_mount_is_missing(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"EDGE_DB":tmp}, clear=True):
            self.assertEqual(replica.replica_path(), Path(tmp))
            for value in ["", "0", "1.5", "513", "004", "-2", "4"]:
                os.environ["EDGE_REPLICA_TMPFS_GIB"] = value
                with self.assertRaises(ValueError):
                    replica.replica_path()
                self.assertEqual(os.environ["EDGE_DB"], tmp)
                self.assertNotIn("EDGE_RESTORE_RESERVE_MIB", os.environ)

    def test_dedicated_owned_mount_is_required(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {
            "EDGE_DB":"/disk", "EDGE_REPLICA_TMPFS_GIB":"4", "EDGE_CHECKPOINT_DIRECT":"1"}, clear=True):
            root = Path(tmp)
            record = f"1 2 0:99 / {root} rw,nosuid - tmpfs tmpfs rw"
            volume = os.statvfs_result((4096,4096,1<<20,1<<20,1<<20,100,100,100,0,255))
            with patch.object(replica, "VOLATILE", root), patch.object(Path, "read_text", return_value=record) as mounts, \
                 patch("os.statvfs", return_value=volume):
                mounts.return_value = record.replace("tmpfs tmpfs","ext4 disk")
                with self.assertRaisesRegex(ValueError, "tmpfs"):
                    replica.replica_path()
                mounts.return_value = record.replace(str(root), str(root)+"/other")
                with self.assertRaisesRegex(ValueError, "tmpfs"):
                    replica.replica_path()
                mounts.return_value = record
                os.environ["EDGE_REPLICA_TMPFS_GIB"] = "8"
                with self.assertRaisesRegex(ValueError,"capacity"):
                    replica.replica_path()
                os.environ["EDGE_REPLICA_TMPFS_GIB"] = "4"
                root.chmod(0o755)
                with self.assertRaisesRegex(ValueError,"owner"):
                    replica.replica_path()
                root.chmod(0o700)
                self.assertEqual(replica.replica_path(),root/"replica")
                self.assertEqual(os.environ["EDGE_DB"],str(root/"replica"))
                self.assertEqual(os.environ["EDGE_CHECKPOINT_DIRECT"],"0")
                self.assertEqual(os.environ["EDGE_RESTORE_RESERVE_MIB"],"820")
