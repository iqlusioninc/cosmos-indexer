"""Exercise a disposable, three-server TLS JetStream cluster on Linux loopback.

This test owns only processes it starts and files in a fresh temp directory.
Run it after building the root binaries and services/jetstream.
"""
from contextlib import ExitStack
import errno
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time

from replica import recover
from storage import Directory, canonical, publish, run, require

def binary(name):
    default = "services/jetstream/target/debug" if name == "stream" else "target/debug"
    return str((Path(os.getenv("INDEXER_BIN_DIR",default))/("cosmos-"+name)).resolve())


EDGE = binary("edge")
ORIGIN = binary("origin")
STREAM = binary("stream")


def eventually(fn, seconds=30):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        try:
            result=fn()
            if result:
                return result
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(.1)
    raise TimeoutError(f"condition failed after {seconds}s at {fn.__code__.co_firstlineno}")


def group_active(pgid):
    # The bridge can exit while its child is still closing the edge
    # listener. Orphaned zombies can keep a group ID alive in containers,
    # but they have already released their file descriptors.
    try:
        os.killpg(pgid,0)
    except ProcessLookupError:
        return False
    if not Path("/proc/self/stat").exists():
        return True
    for entry in Path("/proc").glob("[0-9]*/stat"):
        try:
            # comm may itself contain spaces and closing parentheses.
            state,_,group,*_ = entry.read_bytes().rsplit(b") ",1)[1].split()
        except (FileNotFoundError,ProcessLookupError,PermissionError):
            continue
        if int(group)==pgid and state!=b"Z":
            return True
    return False


def release_port(port):
    # Waiting for the bridge PID does not establish that a second edge can
    # listen. Check the actual loopback address without issuing a wallet
    # request. SO_REUSEADDR matches the listener used by Tokio on Linux.
    started=time.monotonic()
    busy=False
    while True:
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
            try:
                probe.bind(("127.0.0.1",port))
            except OSError as exc:
                if exc.errno!=errno.EADDRINUSE or time.monotonic()-started>=5:
                    raise
            else:
                if busy:
                    print(f"Edge port {port} released after {time.monotonic()-started:.3f}s",flush=True)
                return
        busy=True
        time.sleep(.025)


def stop(proc):
    if proc.poll() is not None:
        return
    # A bridge's child edge shares its process group.
    try:
        os.killpg(proc.pid,signal.SIGCONT)
        os.killpg(proc.pid,signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid,signal.SIGKILL)
        proc.wait(timeout=5)
    # Never start the next reader on this port or remove its predecessor's
    # LMDB directory until all members have finished shutting down.
    eventually(lambda:not group_active(proc.pid),seconds=5)
    if getattr(proc,"edge_port",None):
        release_port(proc.edge_port)


def certificates(root):
    def openssl(*args):
        subprocess.run(["openssl",*args],cwd=root,check=True,stderr=subprocess.PIPE)
    openssl("req","-x509","-newkey","rsa:2048","-nodes","-keyout","ca.key","-days","2",
            "-subj","/CN=local-test-ca","-out","broker-ca.pem","-addext","basicConstraints=critical,CA:TRUE")
    openssl("req","-new","-newkey","rsa:2048","-nodes","-keyout","broker.key",
            "-subj","/CN=localhost","-out","request")
    (root/"extensions").write_text("basicConstraints=critical,CA:FALSE\n"
        "subjectAltName=DNS:localhost,IP:127.0.0.11,IP:127.0.0.12,IP:127.0.0.13\n"
        "extendedKeyUsage=serverAuth,clientAuth\n")
    openssl("x509","-req","-in","request","-CA","broker-ca.pem","-CAkey","ca.key",
            "-CAcreateserial","-out","broker.pem","-days","2","-extfile","extensions")
    openssl("genpkey","-algorithm","ed25519","-out","checkpoint.key")
    openssl("pkey","-in","checkpoint.key","-pubout","-out","checkpoint.pem")


def call(port, path="/healthz", data=None):
    conn=http.client.HTTPConnection("127.0.0.1",port,timeout=2)
    try:
        conn.request("GET" if data is None else "POST",path,data)
        r=conn.getresponse()
        return r.status,r.read()
    finally:
        conn.close()


def cluster(root,start,passwords):
    from jinja2 import Environment, StrictUndefined
    hosts={f"js{i}":dict(broker_dns=f"127.0.0.{i+10}") for i in range(1,4)}
    env=Environment(undefined=StrictUndefined)
    env.filters["difference"]=lambda group,omit:[h for h in group if h not in omit]
    template=env.from_string(Path("deploy/ansible/templates/nats.conf.j2").read_text())
    servers=[]
    for offset,(name,host) in enumerate(hosts.items()):
        # Production uses bcrypt. These fresh random credentials never leave the fixture.
        rendered=template.render(inventory_hostname=name,broker_address=host["broker_dns"],
            broker_dns=host["broker_dns"],groups={"brokers":list(hosts)},hostvars=hosts,
            nats_store_bytes=512<<20,**{role+"_hash":v for role,v in passwords.items()})
        config=root/(name+".conf")
        config.write_text(rendered.replace("/etc/cosmos-indexer",str(root))
            .replace("/var/lib/cosmos-indexer",str(root/name)).replace(":8222",f":{18222+offset}"))
        servers.append(start(["nats-server","-c",str(config)]))
    def quorum():
        for proc in servers:
            require(proc.poll() is None,"broker exited")
        states=[json.loads(call(p,"/jsz")[1]) for p in range(18222,18225)]
        return all(s.get("meta_cluster",{}).get("leader") for s in states)
    eventually(quorum)
    return servers,",".join("tls://"+v["broker_dns"]+":4222" for v in hosts.values())


def start_cluster(root,stack):
    def start(args,env=None,stderr=None):
        port=int(env["EDGE_PORT"]) if env and env.get("NATS_USER")=="replica" else None
        if port:
            release_port(port)
        proc=subprocess.Popen(args,env=env,stderr=stderr,start_new_session=True)
        proc.edge_port=port
        stack.callback(stop,proc)
        return proc
    certificates(root)
    passwords={k:secrets.token_hex(24) for k in ("forward","replica","aggregate","admin")}
    for role,value in passwords.items():
        (root/(role+".password")).write_text(value)
    servers,url=cluster(root,start,passwords)
    def environment(role):
        settings=dict(os.environ,NATS_URL=url,NATS_USER=role,NATS_PASSWORD_FILE=str(root/(role+".password")),
                    NATS_CA=str(root/"broker-ca.pem"),STREAM_BOOTSTRAP="seeded",EDGE_BINARY=EDGE,
                    INDEXER_SPOOL=str(root/"spool"),INDEXER_REGISTRY=str(root/"registry.json"),
                    ORIGIN_DB=str(root/"writer"),EDGE_DB=str(root/"reader"),
                    EDGE_ARCHIVE=str(root/"archive"),EDGE_PORT="18080")
        # Only the origin writes objects in a normal deployment. Local
        # wallet labs explicitly opt the reader into serving those files.
        if role == "replica":
            del settings["EDGE_ARCHIVE"]
        return settings
    return servers,start,environment


def test(root,stack):
    servers,start,environment=start_cluster(root,stack)
    registry=json.loads(Path("examples/registry.json").read_bytes())
    for c in registry["chains"]:
        c["enabled"]=c["id"]==1
    config=root/"registry.json"
    config.write_bytes(canonical(registry))
    spool=root/"spool"
    spool.mkdir()
    port=18080
    db,edge,archive=root/"writer",root/"reader",root/"archive"
    def launch(role):
        return start([STREAM,role],environment(role))
    def bounds():
        data=subprocess.check_output([STREAM,"bounds"],env=environment("replica"),timeout=10)
        return tuple(map(int,data.split()))
    def stage(number,line):
        tmp=root/"staged"
        tmp.write_text(line)
        tmp.rename(spool/f"{number:020}.json")
    def ready(seq):
        if call(port)[0]!=200:
            return False
        return json.loads(run(EDGE,edge,"inspect"))["seq"]==seq
    lines=Path(os.getenv("ADR038_TEST_OUTPUT","examples/blocks.jsonl")).read_bytes().splitlines()
    require(len(lines)==3,"expected a seed plus two source blocks")
    data=lines[0]+b"\n"
    seal=canonical(dict(complete_chain=1,chunks=1,sha256=hashlib.sha256(data).hexdigest()))
    subprocess.run([ORIGIN,"seed",config,db,archive],input=data+seal,check=True)
    store=Directory(root/"objects")
    publish(store,EDGE,db,"test",root/"checkpoint.key")
    # Force a publish while no stream exists, before the cluster can accept
    # observations. A missing route must preserve both the process and file.
    stage(1,lines[1].decode())
    log=root/"forward.log"
    forward=start([STREAM,"forward"],environment("forward"),stack.enter_context(log.open("wb")))
    def retrying():
        require(forward.poll() is None,"forwarder exited before the stream was available")
        return b"JetStream publish retry" in log.read_bytes()
    eventually(retrying,10)
    os.kill(forward.pid,signal.SIGSTOP)
    require(len(list(spool.glob("*.json")))==1,"lost unacknowledged observation")
    subprocess.run([STREAM,"provision"],env=environment("admin"),check=True,timeout=30)
    require(bounds()==(2,1),"wrong seeded stream")
    recover(store,EDGE,edge,"test",root/"checkpoint.pem",*bounds())
    writer=launch("aggregate")
    reader=launch("replica")
    eventually(lambda:ready(1))
    os.kill(forward.pid,signal.SIGCONT)
    eventually(lambda:ready(2))
    require(forward.poll() is None,"forwarder failed to recover")
    print("Initial publication retried in the same forwarder and committed at sequence 2",flush=True)
    key=b"\x0a\x10"+bytes.fromhex(run(EDGE,db,"key","118","11"*20))
    status,body=call(port,"/v1/sync",key)
    require(status==200 and (42000000).to_bytes(16,"big") in body,"missing committed balance")
    # A live process with its WAN bridge stalled must stop serving fresh reads.
    os.kill(reader.pid,signal.SIGSTOP)
    eventually(lambda:call(port)[0]==503,9)
    require(call(port,"/v1/sync",key)[0]==503,"stale wallet read")
    os.kill(reader.pid,signal.SIGCONT)
    eventually(lambda:ready(2))
    stop(writer)
    stage(2,lines[1].decode())
    stage(3,lines[2].decode())
    eventually(lambda:not list(spool.glob("*.json")))
    def block_leader():
        for monitor in range(18222,18225):
            js=json.loads(call(monitor,"/jsz?accounts=true&streams=true")[1])
            for account in js.get("account_details",[]):
                for stream in account.get("stream_detail",[]):
                    if stream["name"]=="BLOCKS":
                        leader=stream.get("cluster",{}).get("leader")
                        if leader in ("js1","js2","js3"):
                            return leader
        return None
    leader=eventually(block_leader)
    interrupted=time.monotonic()
    stop(servers[int(leader[-1])-1])
    writer=launch("aggregate")
    def recovered():
        require(writer.poll() is None and reader.poll() is None,"writer or reader exited during leader election")
        return ready(3)
    eventually(recovered,60)
    print(f"BLOCKS leader {leader} removed, ready in {time.monotonic()-interrupted:.3f}s")
    require(bounds()==(2,3),"duplicate delivery changed the cursor")
    stop(reader)
    edge.rename(root/"isolated-reader")
    recover(store,EDGE,edge,"test",root/"checkpoint.pem",*bounds())
    launch("replica")
    eventually(lambda:ready(3),60)
    status,body=call(port,"/v1/sync",key)
    require(status==200 and (42000000).to_bytes(16,"big") not in body,"lost tombstone on recovery")
    print("TLS cluster, dedup, stall, restart, quorum and cold restore passed")


if __name__=="__main__":
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        test(Path(tmp),stack)
