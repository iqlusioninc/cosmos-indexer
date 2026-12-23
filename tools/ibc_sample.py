"""Locate and replay one recent ICS-20 delivery. The transaction index
provides candidate heights only. cosmos-source verifies committed blocks,
the packet identity, wallet transitions and the recipient's bank delta.
"""
import argparse
from pathlib import Path
import json
import os
import subprocess
import sys
from urllib.error import HTTPError, URLError

from events import attributes, payload
from proofs import request, succeeded, un64
from route import read_config, CONFIG
from storage import require


class RpcError(Exception):
    """A diagnostic that never prints the node URL or raw reply."""


def rpc(url,method,params):
    try:
        response = request(url,dict(jsonrpc="2.0",id=1,method=method,params=params))
    except HTTPError as exc:
        raise RpcError(f"{method} returned HTTP {exc.code}") from None
    except (URLError,OSError) as exc:
        raise RpcError(f"{method} transport failure ({type(exc).__name__})") from None
    except ValueError:
        raise RpcError(f"{method} returned invalid or oversized data") from None
    if isinstance(response.get("error"),dict):
        code=response["error"].get("code")
        text=str(response["error"]).lower()
        cause=next((s for s in ("indexing is disabled", "disabled", "timeout", "invalid params",
                                 "query syntax", "rate limit", "parse error") if s in text),"unavailable")
        raise RpcError(f"{method} RPC error {code if type(code) is int else 'unknown'} ({cause})")
    require(response.get("result") is not None and not response.get("error"),
            f"{method} unavailable on this RPC")
    return response["result"]


def tip(url,network):
    status = rpc(url,"status",{})
    require(status["node_info"]["network"]==network and status["sync_info"]["catching_up"] is False,
            "wrong network or node not synchronized")
    return int(status["sync_info"]["latest_block_height"])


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
    rows = rpc(url,"tx_search",params).get("txs") or []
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
    a = tip(source,chains[local["id"]]["network"])
    b = tip(destination,chains[remote["id"]]["network"])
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
    cli.add_argument("--config",type=Path,default=CONFIG)
    cli.add_argument("--bin",type=Path,default=CONFIG.parent/"target/debug/cosmos-source")
    args = cli.parse_args()
    try:
        positions = discover(args.source_id,args.channel,os.environ["SOURCE_RPC"],
                             os.environ["DESTINATION_RPC"],args.sequence,args.config)
    except RpcError as exc:
        sys.exit(str(exc))
    except (OSError,AttributeError,KeyError,TypeError,UnicodeError,json.JSONDecodeError):
        sys.exit("unexpected indexed event or RPC configuration")
    except ValueError as e:
        # Do not include provider error responses or malformed event data.
        if str(e).startswith(("no recent indexed","tx_search unavailable","status unavailable",
                              "wrong network","select a reviewed")):
            sys.exit(str(e))
        sys.exit("invalid indexed event")
    print("Selected packet and heights",*positions,flush=True)
    run = subprocess.run([args.bin,"audit-ibc",args.config/"chains.json",*positions])
    raise SystemExit(run.returncode)


if __name__=="__main__":
    main()
