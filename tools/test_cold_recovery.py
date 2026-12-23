import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

import cold_recovery as cold
from r2_integration import Fixture


class Running:
    def poll(self):
        return None


class Recovery(unittest.TestCase):
    @patch("storage.PART_BYTES",3)
    def test_transfer_tracks_all_ranges_even_if_out_of_order(self):
        transfer=cold.Transfer(time.monotonic())
        for part in ("bytes=6-6","bytes=0-2","bytes=0-2"):
            transfer.record(part)
        with self.assertRaisesRegex(ValueError,"byte ranges"):
            transfer.timing(7)
        transfer.record("bytes=3-5")
        self.assertEqual(transfer.timing(7)["ranges"],3)

    @patch("cold_recovery.call",side_effect=ConnectionRefusedError)
    @patch("cold_recovery.time.sleep")
    @patch("cold_recovery.time.monotonic")
    def test_download_progress_excludes_retries_and_stops_at_install(self,clock,sleep,_):
        info=dict(snapshot_seq=25,frames=5100,key=[7]*16)
        for mode,elapsed in (("retries",200),("installed",100),("continuous",450)):
            with self.subTest(mode=mode), TemporaryDirectory() as tmp:
                db=Path(tmp)
                clock.return_value=1000
                transfer=cold.Transfer(1000)
                if mode=="installed":
                    (db/"data.mdb").touch()
                def tick(_):
                    clock.return_value+=50
                    # Finish a new range every 50s, or retry the second forever.
                    part=len(transfer.ranges)
                    if mode=="retries":
                        part=min(1,part)
                    transfer.record(f"bytes={3*part}-{3*part+2}")
                sleep.side_effect=tick
                reason="recovery timeout" if mode=="continuous" else "no recovery progress"
                with self.assertRaisesRegex(TimeoutError,reason):
                    cold.measure(Running(),db,info,1000,transfer)
                self.assertEqual(clock.return_value-1000,elapsed)

    def test_file_fixture_handles_overlapping_and_open_ranges(self):
        with TemporaryDirectory() as tmp:
            data=Path(tmp)/"object"
            data.write_bytes(b"abcdefgh")
            request=Fixture.__new__(Fixture)
            request.command="GET"
            request.identity=lambda:("key",{})
            request.server=type("Server",(),{"objects":{"key":data}})()
            responses=[]
            request.reply=lambda status,body,**h:responses.append((status,bytes(body),h.get("Content_Range")))
            for headers in ({},{"Range":"bytes=2-4"},{"Range":"bytes=3-"}):
                request.headers=headers
                request.do_GET()
            self.assertEqual(responses,[(200,b"abcdefgh",None),(206,b"cde","bytes 2-4/8"),(206,b"defgh","bytes 3-7/8")])

    @patch("cold_recovery.time.sleep")
    @patch("cold_recovery.subprocess.run")
    @patch("cold_recovery.call")
    def test_measurement_requires_live_http_after_exact_replay(self,call,run,_):
        def counters(seq):
            return 200, (f"cosmos_edge_applied_seq {seq}\ncosmos_edge_commits_total 5100\n"
                        "cosmos_edge_lmdb_file_bytes 4096\n").encode()
        info=dict(snapshot_seq=25,frames=5100,key=[7]*16)
        with TemporaryDirectory() as tmp:
            db=Path(tmp)
            (db/"data.mdb").touch()
            call.side_effect=[(200,b""),counters(25)]
            with self.assertRaisesRegex(ValueError,"premature"):
                cold.measure(Running(),db,info,time.monotonic())
            call.side_effect=[(503,b""),counters(25),(200,b"old")]
            with self.assertRaisesRegex(ValueError,"stale"):
                cold.measure(Running(),db,info,time.monotonic())
            call.side_effect=[(503,b""),counters(25),(503,b""),(200,b""),counters(5119),
                              (200,b""),counters(5125),(200,b"current")]
            result=cold.measure(Running(),db,info,time.monotonic())
            self.assertEqual(result["seq"],5125)
            self.assertTrue(result["checked_stale_read"])
            self.assertEqual(run.call_args.kwargs["input"],b"current")
            self.assertEqual(json.loads(run.call_args.args[0][-1]),info)
