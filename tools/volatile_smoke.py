"""Verify the opt-in replica mount inside a disposable CI systemd unit."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

from replica import replica_path, recover
from storage import Directory, publish, require, run

ROOT = Path(__file__).resolve().parents[1]


def mount_options():
    from jinja2 import Environment, StrictUndefined
    template = Environment(undefined=StrictUndefined, trim_blocks=True).from_string(
        (ROOT / "deploy/ansible/templates/service.j2").read_text())
    settings = dict(home_dir="/var/lib/cosmos-indexer", config_dir="/etc/cosmos-indexer",
                    units={"replica":"/bin/true","tunnel":"/bin/true"}, intervals={},
                    ansible_facts={"getent_passwd":{"cosmos-indexer":["x",os.getuid(),os.getgid()]}})
    for role, size in (("replica",0),("tunnel",1)):
        text = template.render(**settings, item=role, replica_tmpfs_gib=size)
        require("TemporaryFileSystem=" not in text and "EDGE_REPLICA_TMPFS_GIB" not in text,
                "unexpected volatile service")
        require("ExecStart=/bin/true\n" in text, "missing ordinary command")
    text = template.render(**settings, item="replica", replica_tmpfs_gib=1)
    require("ExecStart=/usr/bin/env EDGE_REPLICA_TMPFS_GIB=1 /bin/true\n" in text, "wrong command")
    mount, = [line for line in text.splitlines() if line.startswith("TemporaryFileSystem=")]
    expected = ("TemporaryFileSystem=/run/cosmos-indexer-volatile:rw,nodev,nosuid,noexec,mode=0700,"
                f"uid={os.getuid()},gid={os.getgid()},size=1G")
    require(mount == expected, "unexpected mount configuration")
    return mount


def exercise():
    require(os.getuid() != 0, "run the probe as a service user")
    target = replica_path()
    require(not target.exists() and os.environ["EDGE_RESTORE_RESERVE_MIB"] == "205",
            "expected a new mount with reserved headroom")
    binary = str(ROOT / "target/debug/cosmos-edge")
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        key, pin = root / "key", root / "pin"
        subprocess.run(["openssl","genpkey","-algorithm","ed25519","-out",key], check=True)
        subprocess.run(["openssl","pkey","-in",key,"-pubout","-out",pin], check=True)
        frame = root / "frame"
        frame.write_text('{"global_seq":1,"chain_id":1,"height":123}\n')
        store = Directory(root / "private")
        run(binary, root / "origin", "replay", frame)
        publish(store, binary, root / "origin", "BLOCKS", key)
        require(recover(store,binary,target,"BLOCKS",pin,1,2) == 1, "restore failed")
        frame.write_text('{"global_seq":2,"chain_id":1,"height":124}\n')
        run(binary, target, "replay", frame)
        report = json.loads(run(binary,target,"inspect"))
        require(report["seq"] == 2 and report["volume_bytes"] == 1 << 30
                and 0 < report["available_bytes"] < 1 << 30, "wrong volume or sequence")
        print("Signed restore and replay on private 1 GiB tmpfs passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["--mount-options"]:
        print(mount_options())
    elif sys.argv[1:] == ["--probe"]:
        exercise()
    else:
        raise SystemExit("use --mount-options or --probe in the isolated CI unit")
