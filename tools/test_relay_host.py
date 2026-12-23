from io import BytesIO
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from address import encode
import relay_host as host


class NativeRelay(unittest.TestCase):
    def setUp(self):
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root=Path(tmp.name)
        self.extension="ap"*16
        self.nodes={"cosmoshub-4":{"rest":"https://api.example","rpc":"http://127.0.0.1:26657"}}
        self.endpoints=self.root/"endpoints.json"
        self.endpoints.write_bytes(host.canonical(self.nodes))
        self.input=dict(action="recv",signer=encode("osmo",bytes(20)),gas="220000",fee="123uosmo",
                        record=dict(source_id=1,channel="channel-141",sequence="7",ack=None,
                                    packet=dict(height="10",hash="ab"*32)))

    @staticmethod
    def frame(raw):
        return host.SIZE.pack(len(raw))+raw

    def decode(self,raw):
        self.assertEqual(len(raw)-4,host.SIZE.unpack(raw[:4])[0])
        return json.loads(raw[4:])

    def ask(self,**change):
        dest=BytesIO()
        source=BytesIO(self.frame(host.canonical(dict(self.input,**change))))
        host.answer(self.root,source,dest)
        return self.decode(dest.getvalue())

    @patch("relay_host.packet_status")
    @patch("relay_host.prepare_plan")
    def test_packet_status_never_requires_fees_or_prepares_a_transaction(self,planner,inspect):
        inspect.return_value={"action":"timeout","proof_verified":False}
        body=host.canonical(dict(action="status",record=self.input["record"]))
        out=BytesIO()
        host.answer(self.root,BytesIO(self.frame(body)),out)
        self.assertEqual(self.decode(out.getvalue()),{"status":inspect.return_value})
        self.assertEqual(self.ask(action="status"),{"error":"unverified"})
        planner.assert_not_called()

    @patch("relay_host.prepare_plan")
    def test_only_the_unsigned_review_uses_the_pinned_configuration(self,planner):
        planner.return_value=({"network":"osmosis-1"},{"ignored":True})
        self.assertEqual(self.ask(),{"plan":{"network":"osmosis-1"}})
        planner.assert_called_once_with("recv",self.input["record"],self.input["signer"],"123uosmo",220000,
                                        endpoints=self.nodes,config=self.root)
        planner.side_effect=ValueError("packet has timed out")
        self.assertEqual(self.ask(),{"error":"expired"})
        planner.side_effect=ValueError("provider information that must stay local")
        self.assertEqual(self.ask(),{"error":"unverified"})
        planner.side_effect=None
        planner.return_value=({"large":"x"*host.MAX_PLAN},{})
        self.assertEqual(self.ask(),{"error":"unverified"})

    @patch("self_relay.events.extract")
    def test_never_accepts_endpoint_path_command_or_key_arguments(self,extract):
        for change in (dict(rpc="https://example.net/"),dict(endpoints=self.nodes),dict(cmd="transfer"),
                       dict(path="/example"),dict(key="example"),dict(action="ack"),dict(action="send"),
                       dict(gas=True),dict(gas=str(2**64)),dict(fee="0uosmo"),dict(signer="not an address"),
                       dict(record=dict(self.input["record"],source_id=True)),
                       dict(record=dict(self.input["record"],path="not-allowed"))):
            self.assertIn("error",self.ask(**change))
        extract.assert_not_called()

    def test_bounds_and_duplicate_fields(self):
        for raw in (b"",b"123",host.SIZE.pack(0),host.SIZE.pack(host.LIMIT+1),host.SIZE.pack(7)+b"xx",
                    self.frame(b'{"x":1,"x":2}'),self.frame(b"\xff")):
            with self.assertRaises(ValueError):
                host.request(BytesIO(raw))

    def test_isolated_host_requires_exact_extension_and_fresh_directory(self):
        verifier=self.root/"cosmos-verify"
        verifier.write_text("#!/bin/sh\nexit 1\n")
        verifier.chmod(0o700)
        out=self.root/"private"
        config=host.route.CONFIG
        path=host.stage(out,self.extension,config,self.endpoints,verifier)
        manifest=json.loads(path.read_bytes())
        self.assertEqual(manifest["name"],host.NAME)
        allowed=host.origin(self.extension)
        self.assertEqual(manifest["allowed_origins"],[allowed])
        self.assertEqual(out.stat().st_mode&0o777,0o700)
        self.assertTrue(Path(manifest["path"]).is_absolute())
        with self.assertRaises(FileExistsError):
            host.stage(out,self.extension,config,self.endpoints,verifier)
        for origin in ("https://example.org/",allowed+"path",allowed.removesuffix("/"),allowed):
            proc=subprocess.run([manifest["path"],origin],cwd=self.root,input=self.frame(b"{}"),
                                env={"PATH":os.defpath},capture_output=True,timeout=10)
            if origin==allowed:
                self.assertEqual(proc.returncode,0,proc.stderr)
                self.assertEqual(self.decode(proc.stdout),dict(error="unverified"))
            else:
                self.assertNotEqual(proc.returncode,0)
                self.assertFalse(proc.stdout)

    def test_configuration_rejects_insecure_or_cross_origin_devices(self):
        for ident in ("*", "p"*31, "x"*32, "a"*32+"/"):
            with self.assertRaises(ValueError):
                host.origin(ident)
        for url in ("http://example.org","https://user@example.org","file:///etc","https://example.org/#a",
                    "https://example.org?query","http://localhost:8080"):
            self.nodes["cosmoshub-4"]["rpc"]=url
            self.endpoints.write_bytes(host.canonical(self.nodes))
            with self.assertRaises(ValueError):
                host.locations(host.route.CONFIG,self.endpoints)
