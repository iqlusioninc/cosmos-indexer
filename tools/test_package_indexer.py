from hashlib import sha256
from pathlib import Path
import tarfile
import tempfile
import unittest

from package_indexer import BINS, PREFIX, ROOT, pack


class Bundle(unittest.TestCase):
    def test_exact_files_integrity_and_reproducible_header(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)
            for name in BINS:
                file=path/name
                file.write_bytes(bytes.fromhex("7f454c460201")+bytes(12)+b"\x3e\x00")
                file.chmod(0o755)
            (path/"other").write_text("local data")
            out=path/"operator.tar.gz"
            digest=pack(ROOT,path,"3"*40,out)
            self.assertEqual(digest,pack(ROOT,path,"3"*40,out))
            with tarfile.open(out) as bundle:
                names={file.name.removeprefix(PREFIX+"/"):file for file in bundle}
                self.assertNotIn("other",names)
                self.assertEqual(names["lab"].mode,0o755)
                self.assertTrue(all(f.isfile() for f in names.values()))
                manifest=bundle.extractfile(names.pop("SHA256SUMS")).read().decode()
                self.assertEqual({name:sha256(bundle.extractfile(file).read()).hexdigest()
                                  for name,file in names.items()},
                                 {line[66:]:line[:64] for line in manifest.splitlines()})
            (path/BINS[0]).unlink()
            (path/BINS[0]).symlink_to(path/BINS[1])
            with self.assertRaisesRegex(ValueError,"linked"):
                pack(ROOT,path,"3"*40,out)
            self.assertEqual(sha256(out.read_bytes()).hexdigest(),digest)
