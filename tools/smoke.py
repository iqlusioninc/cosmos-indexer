"""Exercise sync, SSE and feed shutdown on a temporary replica."""
import http.client
import os
import subprocess
import tempfile
import time


def call(path, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", 8080, timeout=3)
    conn.request("GET" if body is None else "POST", path, body)
    return conn.getresponse()


with tempfile.TemporaryDirectory() as db:
    with subprocess.Popen(["target/debug/cosmos-edge", "serve"],
                          env=dict(os.environ, EDGE_DB=db, EDGE_MAP_GIB="96"),
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as edge:
        try:
            assert edge.stdout.readline() == b"0\n"
            assert call("/healthz").status == 503
            edge.stdin.write(bytes(12))
            edge.stdin.flush()
            for _ in range(100):
                if call("/healthz").status == 200:
                    break
                time.sleep(.01)
            key = b"\x0a\x10" + bytes(16)
            events = call("/v1/stream", key)
            assert events.status == 200
            amount = bytes(15) + b"\x07"
            change = key + bytes.fromhex("10011a1408011210") + amount
            frame = bytes.fromhex("080110011801222a") + change
            edge.stdin.write(len(frame).to_bytes(4, "big") + frame +
                             bytes(11) + b"\x01")
            edge.stdin.flush()
            assert edge.stdout.readline() == b"1\n"
            assert events.readline().strip() == b"event: sync"
            assert events.readline().strip() == b"data: 1"
            assert call("/v1/sync", key).read() == bytes.fromhex("080210011a2a") + change
            assert call("/v1/sync", key + b"\x10\x01").read() == b"\x10\x01"
            assert call("/v1/sync", b"").status == 400
            report = call("/metrics").read().decode().splitlines()
            assert f"cosmos_edge_frame_bytes_total {len(frame)}" in report
            assert f"cosmos_edge_sync_bytes_total {len(change)+8}" in report
            assert "cosmos_edge_summaries_total 0" in report
            assert "cosmos_edge_stream_opens_total 1" in report
            assert "cosmos_edge_sync_total 2" in report
            assert f"cosmos_edge_lmdb_map_bytes {96 << 30}" in report
            storage=dict(line.split() for line in report if line.startswith("cosmos_edge_volume_"))
            assert 0 < int(storage["cosmos_edge_volume_available_bytes"]) <= int(storage["cosmos_edge_volume_bytes"])
            for payload, expected in [(b"\xff"*4, 503), (bytes(11)+b"\x01", 200)]:
                edge.stdin.write(payload)
                edge.stdin.flush()
                for _ in range(100):
                    if call("/healthz").status == expected:
                        break
                    time.sleep(.01)
                else:
                    raise AssertionError("consumer recovery readiness did not change")
            assert call("/v1/sync", key + b"\x10\x01").read() == b"\x10\x01"
            edge.stdin.close()
            for _ in range(100):
                if call("/healthz").status == 503:
                    break
                time.sleep(.01)
            else:
                raise AssertionError("feed remained healthy after EOF")
        finally:
            edge.kill()
