"""Exercise the R2 adapter with real boto3 against an ephemeral S3-shaped TLS endpoint.

This covers request shapes and the configured transfer manager without a cloud
account. The loopback fixture is not a general S3 emulator or a pricing probe.
"""
import argparse
from contextlib import contextmanager
import hashlib
import io
import json
import mmap
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import re
import ssl
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import parse_qs, urlsplit
from unittest.mock import patch

from storage import CACHE, MANIFEST, PRIVATE, R2, publish, require, restore, run, upload_archive


class Fixture(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def identity(self):
        url = urlsplit(self.path)
        require(self.headers.get("Authorization", "").startswith("AWS4-HMAC-SHA256 "),
                "expected a signed request")
        bucket, name = url.path.lstrip("/").split("/", 1)
        require(bucket in ("private", "public") and (bucket == "private") == name.startswith("v2/"),
                "crossed storage boundary")
        return name, parse_qs(url.query, keep_blank_values=True)

    def reply(self, status=200, body=b"", **headers):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for key, value in headers.items():
            self.send_header(key.replace("_", "-"), value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        name, _ = self.identity()
        raw = self.server.objects[name]
        if isinstance(raw,Path):
            # Recovery tests can serve a multi-GB checkpoint without
            # materializing another copy in the fixture's Python heap.
            with raw.open("rb") as file, mmap.mmap(file.fileno(),0,access=mmap.ACCESS_READ) as data:
                with memoryview(data) as view:
                    self.send_bytes(view)
            if self.command == "GET" and hasattr(self.server, "on_range"):
                self.server.on_range(self.headers.get("Range"))
        else:
            self.send_bytes(raw)

    def send_bytes(self,raw):
        headers = dict(ETag='"fixture"', Accept_Ranges="bytes")
        if "Range" in self.headers:
            m = re.fullmatch("bytes=([0-9]+)-([0-9]*)", self.headers["Range"])
            start, end = int(m[1]), int(m[2]) if m[2] else len(raw)-1
            end = min(end, len(raw)-1)
            self.reply(206, raw[start:end+1], Content_Range=f"bytes {start}-{end}/{len(raw)}", **headers)
        else:
            self.reply(200, raw, **headers)

    def do_PUT(self):
        name, query = self.identity()
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        if "partNumber" in query:
            require(query["uploadId"] == ["test-id"], "missing upload ID")
            number = int(query["partNumber"][0])
            self.server.parts[number] = raw
            return self.reply(ETag=f'"part-{number}"')
        if name.startswith("v2/"):
            require(self.headers["Cache-Control"] == PRIVATE, "cacheable checkpoint")
        else:
            require(self.headers.get("If-None-Match") == "*" and self.headers["Cache-Control"] == CACHE,
                    "unconditional archive PUT")
            require(self.headers["Content-Type"] == "application/x-protobuf"
                    and self.headers["Content-Encoding"] == "zstd", "wrong archive encoding")
            if name in self.server.objects:
                return self.reply(412, b"<Error><Code>PreconditionFailed</Code></Error>")
        self.server.objects[name] = raw
        self.reply(ETag='"fixture"')

    def do_POST(self):
        name, query = self.identity()
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if "uploads" in query:
            require(self.headers["Cache-Control"] == PRIVATE, "multipart metadata missing")
            return self.reply(200, b"<InitiateMultipartUploadResult><UploadId>test-id</UploadId>"
                              b"</InitiateMultipartUploadResult>", Content_Type="application/xml")
        require(query["uploadId"] == ["test-id"] and b"CompleteMultipartUpload" in raw,
                "invalid multipart completion")
        parts = self.server.parts
        require(sorted(parts) == [1, 2] and len(parts[1]) == 8*1024**2, "unexpected part sizing")
        self.server.objects[name] = parts[1] + parts[2]
        self.reply(200, b'<CompleteMultipartUploadResult><ETag>"fixture"</ETag></CompleteMultipartUploadResult>',
                   Content_Type="application/xml")


def exercise(tmp, server):
    public = R2("public")
    private = R2("private")
    file = tmp/"payload"
    name = "history/" + "1"*64 + ".pb.zst"
    file.write_bytes(b"archive fixture")
    public.put(name, file, CACHE)
    public.put(name, file, CACHE)
    file.write_bytes(b"changed fixture")
    try:
        public.put(name, file, CACHE)
    except ValueError as error:
        require("immutable R2 object conflict" in str(error), "unexpected collision error")
    else:
        raise AssertionError("archive overwrite accepted")
    require(server.objects[name] == b"archive fixture", "archive replaced")
    if os.getenv("EDGE_BINARY"):
        raw = b"same sealed page"
        name = "history/"+hashlib.sha256(raw).hexdigest()+".pb.zst"
        header = bytes.fromhex("28b52ffd20")+bytes([len(raw)])
        first = header+((len(raw)<<3)|1).to_bytes(3,"little")+raw
        second = header+(len(raw)<<3).to_bytes(3,"little")+raw+bytes([1,0,0])
        file.write_bytes(second)
        public.put(name,file,CACHE)
        file.write_bytes(first)
        public.put(name,file,CACHE)
        require(server.objects[name] == second,"recompressed page replaced original")
    pages = tmp / "spool" / "history"
    pages.mkdir(parents=True)
    for i in range(20):
        (pages / f"{i:064x}.pb.zst").write_bytes(str(i).encode())
    count = upload_archive(public, pages.parent, spool=True, workers=4)
    require(count == 20 and not list(pages.iterdir()), "history backlog did not drain")
    require(all(server.objects[f"history/{i:064x}.pb.zst"] == str(i).encode() for i in range(count)),
            "incorrect concurrent archive payload")

    file.write_bytes(b"1" * (8*1024**2) + b"2" * 131072)
    digest = hashlib.sha256(file.read_bytes()).hexdigest()
    key = "v2/checkpoints/" + digest + ".lmdb.zst"
    private.put(key, file, PRIVATE)
    private.get(key, tmp/"restored", file.stat().st_size)
    require((tmp/"restored").read_bytes() == file.read_bytes(), "multipart mismatch")
    sink = io.BytesIO()
    private.stream(key, sink, file.stat().st_size)
    require(sink.getvalue() == file.read_bytes(), "range stream not reassembled in order")
    with patch("storage.PART_BYTES", 512 * 1024):
        sink = io.BytesIO()
        private.stream(key, sink, file.stat().st_size)
        require(sink.getvalue() == file.read_bytes(), "multi-window range stream out of order")
    try:
        private.stream(key, io.BytesIO(), file.stat().st_size - 1)
    except ValueError as error:
        require("wrong checkpoint size" in str(error), "unexpected length error")
    else:
        raise AssertionError("accepted inconsistent signed size")
    for seq in (1, 2):
        file.write_text(str(seq))
        private.put(MANIFEST, file, PRIVATE, replace=True)
    require(server.objects[MANIFEST] == b"2", "manifest did not advance")
    try:
        private.get(key, tmp/"oversize", 1024)
    except ValueError:
        require(not (tmp/"oversize").exists(), "oversize object was downloaded")
    else:
        raise AssertionError("accepted oversized object")
    print("Verified SigV4 request headers, immutable archive, multipart snapshot and private manifest")


def exercise_checkpoint(tmp, server, binary):
    store = R2("private")
    key, pin = tmp / "checkpoint.key", tmp / "checkpoint.pem"
    subprocess.run(["openssl", "genpkey", "-algorithm", "ed25519", "-out", key], check=True)
    subprocess.run(["openssl", "pkey", "-in", key, "-pubout", "-out", pin], check=True)
    db, frame, replica = tmp / "writer", tmp / "frame", tmp / "replica"
    frame.write_text('{"global_seq":1,"chain_id":1,"height":7}\n')
    run(binary, db, "replay", frame)
    signed = publish(store, binary, db, "BLOCKS", key)
    received = restore(store, binary, replica, "BLOCKS", pin)
    require(received == signed and json.loads(run(binary, replica, "inspect"))["seq"] == 1,
            "unexpected signed checkpoint result")
    idx = "v2/checkpoints/" + signed["index_sha256"] + ".idx"
    server.objects[idx] = bytes(len(server.objects[idx]))
    try:
        restore(store, binary, tmp / "corrupted", "BLOCKS", pin)
    except ValueError as error:
        require("bad index digest" in str(error), "unexpected integrity error")
    else:
        raise AssertionError("accepted a corrupted frame index")
    require(not (tmp / "corrupted").exists(), "published damaged replica")
    print("Signed LMDB restore over loopback TLS and invalid index rejection passed")


@contextmanager
def endpoint(tmp):
    with ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as server:
        cert, key = tmp/"test.crt", tmp/"test.key"
        subprocess.run(["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-x509",
                        "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                        "-days", "1", "-keyout", key, "-out", cert], check=True,
                       stderr=subprocess.DEVNULL)
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        server.socket = tls.wrap_socket(server.socket, server_side=True)
        server.objects, server.parts = {}, {}
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server, {
                "AWS_CA_BUNDLE": str(cert), "AWS_EC2_METADATA_DISABLED": "true",
                "AWS_ACCESS_KEY_ID": "fixture", "AWS_SECRET_ACCESS_KEY": "fixture",
                "R2_ENDPOINT": f"https://127.0.0.1:{server.server_port}",
                "HOME": str(tmp),
            }
        finally:
            server.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--edge", help="also round-trip a signed LMDB checkpoint with this binary")
    args = parser.parse_args()
    with TemporaryDirectory() as work, endpoint(Path(work)) as (server, env):
        with patch.dict(os.environ,dict(env,EDGE_BINARY=args.edge or ""),clear=True):
            exercise(Path(work),server)
            if args.edge:
                exercise_checkpoint(Path(work),server,args.edge)


if __name__ == "__main__":
    main()
