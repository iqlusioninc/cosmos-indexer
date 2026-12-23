"""Locate and replay one recent ICS-20 delivery. State queries or the
transaction index select heights only. cosmos-source verifies committed blocks,
the packet identity, wallet transitions and the recipient's bank delta.
"""
import argparse
from pathlib import Path
import json
import os
import subprocess
import sys
import packet_state

from events import attributes, payload
from proofs import succeeded, un64
from route import read_config, select, CONFIG
from storage import require


def search(url,kind,source,dest,tip_height,sequence=None):
    """Bound the query and then recheck all attributes on the same event.
    A relayer transaction can contain several unrelated packets.
    """
    require(kind in ("send_packet","write_acknowledgement","acknowledge_packet"),
            "unexpected IBC event type")
    where = [f"{kind}.packet_src_channel='{source}'", f"{kind}.packet_dst_channel='{dest}'",
             f"tx.height > {max(0,tip_height-2000)}",f"tx.height < {tip_height}"]
    if sequence is not None:
        where.append(f"{kind}.packet_sequence='{int(sequence)}'")
    params = dict(query=" AND ".join(where),prove=False,page="1",per_page="8",order_by="desc")
    rows = packet_state.rpc(url,"tx_search",params).get("txs") or []
    for tx in rows:
        result = tx["tx_result"]
        if not succeeded(result) or not max(0,tip_height-2000)<int(tx["height"])<tip_height:
            continue
        for event in result.get("events",[]):
            if event.get("type")!=kind:
                continue
            attrs = attributes(event)
            if (attrs.get("packet_src_port")!="transfer" or attrs.get("packet_dst_port")!="transfer"
                    or attrs.get("packet_src_channel")!=source or attrs.get("packet_dst_channel")!=dest):
                continue
            number = int(attrs["packet_sequence"])
            if number>0 and (sequence is None or sequence==number):
                yield number,int(tx["height"]),attrs


def discover(chain,channel,source,destination,sequence=None,config=CONFIG):
    chains,routes = read_config(config)
    require((chain,channel) in routes,"select a reviewed transfer route")
    local,remote = routes[(chain,channel)]
    other = remote["channel"]
    a = packet_state.tip(source,chains[local["id"]]["network"])
    b = packet_state.tip(destination,chains[remote["id"]]["network"])
    for i,(number,ack,_) in enumerate(search(source,"acknowledge_packet",channel,other,a,sequence)):
        if i>=3:
            break
        sent = next(search(source,"send_packet",channel,other,a,number),None)
        if not sent or not 1<=ack-sent[1]<=64:
            continue
        # Keep the sample to a plain transfer. An intentional swap or onward
        # packet does not leave the original amount in the receiver's bank.
        data = json.loads(un64(payload(sent[2],"packet_data")))
        if data.get("memo") or not data.get("receiver","").startswith(chains[remote["id"]]["hrp"]+"1"):
            continue
        receipt = next(search(destination,"write_acknowledgement",channel,other,b,number),None)
        if receipt and json.loads(un64(payload(receipt[2],"packet_ack"))).get("result")=="AQ==":
            return [str(chain),channel,other,str(number),str(sent[1]),str(receipt[1]),str(ack)]
    raise ValueError("no recent indexed plain transfer found for this route")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source_id",type=int)
    cli.add_argument("channel")
    cli.add_argument("--sequence",type=int)
    cli.add_argument("--state",action="store_true",help="locate recent packets via committed IBC state instead of tx_search")
    cli.add_argument("--config",type=Path,default=CONFIG)
    cli.add_argument("--bin",type=Path,default=CONFIG.parent/"target/debug/cosmos-source")
    args = cli.parse_args()
    try:
        source,destination=os.environ["SOURCE_RPC"],os.environ["DESTINATION_RPC"]
        if args.state:
            selected=select(*read_config(args.config),args.source_id,args.channel)
            selected["source"]["rpc"]=source
            selected["destination"]["rpc"]=destination
            positions=packet_state.delivery(selected,args.sequence)
        else:
            positions=discover(args.source_id,args.channel,source,destination,args.sequence,args.config)
    except packet_state.RpcError as exc:
        sys.exit(str(exc))
    except (OSError,AttributeError,KeyError,TypeError,UnicodeError,json.JSONDecodeError):
        sys.exit("unexpected indexed event or RPC configuration")
    except ValueError as e:
        # Do not include provider error responses or malformed event data.
        if str(e).startswith(("no recent ","tx_search unavailable","status unavailable","packet state is pruned",
                              "packet transition","packet older","channel has no","packet sequence outside",
                              "wrong network","select a reviewed")):
            sys.exit(str(e))
        sys.exit("invalid indexed event")
    print("Selected packet and heights",*positions,flush=True)
    run = subprocess.run([args.bin,"audit-ibc",args.config/"chains.json",*positions])
    raise SystemExit(run.returncode)


if __name__=="__main__":
    main()
