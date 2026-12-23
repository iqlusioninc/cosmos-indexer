from hashlib import sha256
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import unittest

from package_indexer import BINS, PREFIX, ROOT, pack
import package_relay


class Bundle(unittest.TestCase):
    def test_relay_launcher_imports_only_from_its_package(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)
            stage=path/"stage"
            for name in package_relay.FILES:
                (stage/name).parent.mkdir(parents=True,exist_ok=True)
                shutil.copyfile(ROOT/name,stage/name)
            tools=stage/"target"/"relay"
            tools.mkdir(parents=True)
            for name in package_relay.COMMANDS:
                (tools/("cosmos-"+name)).write_bytes(bytes.fromhex("7f454c460201")+bytes(12)+b"\x3e\x00")
            archive=path/"relay.tar.gz"
            package_relay.pack(stage,archive)
            with tarfile.open(archive) as bundle:
                bundle.extractall(path/"unpacked",filter="data")
            launcher=path/"unpacked"/package_relay.PREFIX/"cosmos-self-relay"
            for name in ("LICENSE", "LICENSE-APACHE", "LICENSE-MIT"):
                self.assertEqual((launcher.parent/name).read_bytes(), (ROOT/name).read_bytes())
            help_text=subprocess.check_output([launcher,"--help"],cwd=path,text=True)
            self.assertIn("--packet",help_text)
            self.assertIn("--journey",help_text)
            host=launcher.parent/"tools/relay_host.py"
            output=subprocess.check_output(["python3","-EBs",host,"--help"],cwd=path,text=True)
            self.assertIn("--extension-id",output)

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
                for name in ("LICENSE", "LICENSE-APACHE", "LICENSE-MIT"):
                    self.assertEqual(bundle.extractfile(names[name]).read(), (ROOT/name).read_bytes())
                self.assertNotIn("other",names)
                self.assertEqual(names["lab"].mode,0o755)
                self.assertEqual(names["demo"].mode,0o755)
                self.assertEqual(names["cosmos-self-relay"].mode,0o755)
                self.assertEqual(names["bin/cosmos-tx-gateway"].mode,0o755)
                self.assertIn(b"](docs/routing.md)",bundle.extractfile(names["README.md"]).read())
                for name in ("docs/routing.md","deploy/routing/cosmos-tx-gateway.service",
                             "deploy/routing/gateway.json.example","deploy/routing/routes.json.example"):
                    self.assertEqual(bundle.extractfile(names[name]).read(),(ROOT/name).read_bytes())
                self.assertIn(b'$root/bin:',bundle.extractfile(names["cosmos-self-relay"]).read())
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
