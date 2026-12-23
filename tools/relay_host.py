"""Build a one-shot local Chrome messaging host for unsigned ICS-20 plans.

This command only writes a new directory. Registration is a separate user
action. Chrome's request can never choose an endpoint, program, file or key.
"""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import signal
import struct
import subprocess
import sys
from urllib.parse import urlsplit

import route
from self_relay import packet_status, positive, prepare_plan
from storage import canonical, require

NAME = "org.iqlusion.cosmos_indexer_relay"
LIMIT = 8192
MAX_PLAN = 512 * 1024
SIZE = struct.Struct("=I")
MODULES = ("address","events","packet","packet_state","proofs","relay","relay_host",
           "route","self_relay","storage")
RUNNER = b"""#!/usr/bin/python3 -I
import sys
from pathlib import Path
root = Path(__file__).resolve().parent
sys.path.insert(0, str(root))
from relay_host import serve
serve(root)
"""


def origin(extension):
    require(isinstance(extension,str) and re.fullmatch("[a-p]{32}",extension),
            "expected a Chrome extension ID")
    return "chrome-extension://"+extension+"/"


def locations(config,endpoints):
    chains,_ = route.read_config(config)
    known = {c["network"] for c in chains.values()}
    data = json.loads(endpoints.read_bytes())
    require(isinstance(data,dict) and data and data.keys()<=known,"unrecognized network")
    for pair in data.values():
        require(isinstance(pair,dict) and set(pair)=={"rpc","rest"},"expected RPC and REST")
        for endpoint in pair.values():
            require(isinstance(endpoint,str) and endpoint.isascii() and all(ord(c)>32 for c in endpoint),
                    "expected a configured endpoint")
            url = urlsplit(endpoint)
            require(url.hostname and not url.query and not url.fragment and url.username is None
                    and "\\" not in endpoint and (url.port is None or url.port>0)
                    and (url.scheme=="https" or
                         url.scheme=="http" and url.hostname in ("127.0.0.1","::1")),
                    "use HTTPS or loopback URLs without credentials, query or fragment")
    return data


def stage(out,extension,config,endpoints,verifier):
    allowed = origin(extension)
    nodes = locations(config,endpoints)
    require(verifier.is_file() and not verifier.is_symlink() and os.access(verifier,os.X_OK),
            "supply the executable cosmos-verify from a trusted build")
    require(os.pathsep not in str(out.resolve()),"unexpected path separator in host directory")
    out.mkdir(mode=0o700)
    root = out.resolve(strict=True)
    for module in MODULES:
        name = module+".py"
        source = Path(__file__).with_name(name)
        require(source.is_file() and not source.is_symlink(),"invalid helper module")
        shutil.copyfile(source,root/name)
    shutil.copyfile(verifier,root/"cosmos-verify")
    (root/"cosmos-verify").chmod(0o700)
    for name in ("chains.json","routes.json"):
        shutil.copyfile(config/name,root/name)
    (root/"endpoints.json").write_bytes(canonical(nodes))
    (root/"origin").write_text(allowed)
    exe = root/"start"
    exe.write_bytes(RUNNER)
    exe.chmod(0o700)
    manifest = root/(NAME+".json")
    manifest.write_bytes(canonical(dict(name=NAME,description="Verify a Cosmos Indexer IBC packet locally",
                                       path=str(exe),type="stdio",allowed_origins=[allowed])))
    return manifest


def request(source):
    prefix = source.read(SIZE.size)
    require(len(prefix)==SIZE.size,"missing message size")
    length, = SIZE.unpack(prefix)
    require(0<length<=LIMIT,"invalid message size")
    body = source.read(length)
    require(len(body)==length,"incomplete message")
    def fields(items):
        data = dict(items)
        require(len(data)==len(items),"duplicate field")
        return data
    data = json.loads(body.decode("utf8"),object_pairs_hook=fields)
    if isinstance(data,dict) and set(data)=={"action","record"} and data["action"]=="status":
        require(isinstance(data["record"],dict),"expected packet reference")
        return data
    require(isinstance(data,dict) and set(data)=={"action","record","signer","fee","gas"}
            and data["action"] in ("recv","ack","timeout") and isinstance(data["signer"],str)
            and len(data["signer"])<=90 and positive(data["gas"]),"invalid request")
    item = data["record"]
    require(isinstance(item,dict) and "ack" in item and
            (item["ack"] is not None)==(data["action"]=="ack"),"unexpected action")
    return data


def answer(root,source,dest):
    try:
        data = request(source)
        nodes = json.loads((root/"endpoints.json").read_bytes())
        require(isinstance(nodes,dict) and nodes,"missing endpoints")
        if data["action"]=="status":
            result = canonical({"status":packet_status(data["record"],endpoints=nodes,config=root)})
        else:
            plan,_ = prepare_plan(data["action"],data["record"],data["signer"],data["fee"],
                                  int(data["gas"]),endpoints=nodes,config=root)
            result = canonical({"plan":plan})
        require(len(result)<=MAX_PLAN,"oversized plan")
    except subprocess.SubprocessError:
        result = canonical({"error":"proof"})
    except OSError:
        result = canonical({"error":"node"})
    except Exception as exc:
        # Provider responses can contain private URLs and address data.
        code = {"client has not reached timeout":"early","packet has timed out":"expired",
                "packet already received":"received","client update or recovery required":"client",
                "packet commitment missing or changed":"commitment",
                "unknown source chain or channel, configure a reviewed route":"channel"}.get(str(exc))
        result = canonical({"error":code or "unverified"})
    dest.write(SIZE.pack(len(result))+result)
    dest.flush()


def serve(root):
    os.umask(0o077)
    if len(sys.argv)!=2 or sys.argv[1]!=(root/"origin").read_text():
        raise SystemExit(1)
    # Resolve the verifier only from this private copy. Use the original TLS
    # environment for deployments with a proxy and private trust roots.
    os.environ["PATH"]=str(root)
    signal.alarm(75)
    answer(root,sys.stdin.buffer,sys.stdout.buffer)


if __name__=="__main__":
    os.umask(0o077)
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out",type=Path,required=True,help="new private directory")
    cli.add_argument("--extension-id",required=True)
    cli.add_argument("--endpoints",type=Path,required=True,help="trusted network to RPC and REST map")
    cli.add_argument("--verifier",type=Path,required=True,help="verified cosmos-verify executable")
    cli.add_argument("--config",type=Path,default=route.CONFIG)
    args=cli.parse_args()
    print(stage(args.out,args.extension_id,args.config,args.endpoints,args.verifier))
