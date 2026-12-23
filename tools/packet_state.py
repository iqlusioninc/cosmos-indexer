"""Locate recent classic IBC packets with height-pinned state reads.

Search results select block coordinates only. The relay planner independently
reads committed events and validates proofs against a live on-chain client.
"""
import hashlib
import json
from urllib.error import HTTPError, URLError

import events
import packet
from proofs import request, succeeded, un64
from storage import require


WINDOW = 2000


class RpcError(Exception):
    """A diagnostic that never prints the node URL or raw reply."""


def rpc(url,method,params):
    events.pace()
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


def transition(end, predicate, start=None):
    """Find the first true height. Only use a monotonic condition over this range."""
    require(end>1 and (start is None or 1<=start<end), "invalid state search interval")
    require(predicate(end), "packet transition not yet confirmed")
    if start is None:
        # The change is often very recent. Probe backwards exponentially
        # to avoid relying on old state on aggressively pruned validators.
        distance=8
        while True:
            lo=max(1,end-distance)
            if not predicate(lo):
                break
            require(distance<WINDOW and lo>1, "packet older than the retained search window")
            distance=min(WINDOW,2*distance)
    else:
        lo=start
        require(not predicate(lo), "packet transition absent from the selected interval")
    hi=end
    while lo+1<hi:
        mid=(lo+hi)//2
        if predicate(mid):
            hi=mid
        else:
            lo=mid
    return hi


class Channel:
    def __init__(self, config):
        self.config=config
        self.rpc=config["rpc"]
        self.path="ports/transfer/channels/"+config["channel"]
        self.end=tip(self.rpc,config["network"])-1
        require(self.end>1,"channel has no confirmed history")
        self.cache={}

    def read(self, kind, height, number=None):
        require(kind in ("nextSequenceSend","commitments","acks","receipts") and 1<=height<=self.end,
                "invalid packet state query")
        require((number is None)==(kind=="nextSequenceSend"),"expected a packet key or a sequence key")
        key=f"{kind}/{self.path}"
        if number is not None:
            require(type(number) is int and 0<number<2**64, "invalid packet sequence")
            key+=f"/sequences/{number}"
        key=key.encode("ascii")
        if (height,key) not in self.cache:
            params=dict(path="/store/ibc/key",data=key.hex().upper(),height=str(height),prove=False)
            row=rpc(self.rpc,"abci_query",params)["response"]
            require(succeeded(row) and row.get("height")==str(height) and un64(row["key"])==key,
                    "packet state is pruned or the query returned a different key or height")
            raw=un64(row.get("value") or "")
            if kind=="receipts":
                require(raw in (b"", b"\x01"),"unexpected unordered receipt")
            else:
                require(not raw or len(raw)==(8 if kind=="nextSequenceSend" else 32),
                        "unexpected IBC state length")
            self.cache[height,key]=raw
        return self.cache[height,key]

    def next_send(self, height):
        value=self.read("nextSequenceSend",height)
        require(value or height<self.end,"channel has no send sequence")
        return int.from_bytes(value,"big")

    def sent(self, number):
        return transition(self.end,lambda h:self.next_send(h)>number)

    def receipt(self, number):
        return transition(self.end,lambda h:bool(self.read("acks",h,number)))

    def removed(self, number, sent):
        # A commitment is absent both before send and after terminal
        # settlement. Its removal is monotonic only after send.
        return transition(min(self.end,sent+64),lambda h:not self.read("commitments",h,number),sent)


def inspect_packet(selected, number, send=None, legacy=False):
    """Read-only guidance. A relay still needs a fresh verified proof.

    Both heights are fixed independently. Rediscover a send only if the
    commitment is live and a wallet has not already supplied its reference.
    """
    require(type(number) is int and 0<number<2**64, "invalid packet sequence")
    src, dst = selected["source"], selected["destination"]
    source, dest = Channel(src), Channel(dst)
    def result(state, action=None):
        target = dst if action=="recv" else src
        return dict(state=state, action=action, signing_network=target["network"] if action else None,
                    source=src["network"], destination=dst["network"],
                    source_height=str(source.end), destination_height=str(dest.end),
                    proof_verified=False)
    if number >= source.next_send(source.end):
        return result("send_unconfirmed")
    stored = source.read("commitments",source.end,number)
    if not stored:
        # Only a terminal event can distinguish acknowledgement from
        # timeout. Never call a missing commitment a successful delivery.
        return result("no_commitment")
    if send is None:
        ref,_ = events.locate(src,source.sent(number),"send_packet",
                              src["channel"],dst["channel"],number,legacy)
        send = int(ref["height"]),ref["hash"]
    require(send[0]<=source.end, "send is newer than the source observation")
    item = events.extract(src,*send,"send_packet",src["channel"],number,legacy)
    require(item["sequence"]==str(number) and item["source_channel"]==src["channel"] and
            item["destination_channel"]==dst["channel"] and packet.commitment(item)==stored,
            "packet commitment changed or unrelated send")
    packet.validate_route(packet.Endpoint(src),packet.Endpoint(dst),item)
    received = dest.read("receipts",dest.end,number)
    ack = dest.read("acks",dest.end,number)
    require(not ack or received, "acknowledgement without a receipt")
    if ack:
        return result("ack_available","ack")
    if received:
        return result("waiting_for_ack")
    block = rpc(dest.rpc,"block",{"height":str(dest.end)})["block"]["header"]
    require(block["height"]==str(dest.end), "wrong destination header height")
    if packet.expired(item,dst["network"],block):
        return result("timeout_reached","timeout")
    return result("awaiting_delivery","recv")


def reference(selected, number, acknowledgement, legacy=False):
    """Recover the same local references as a wallet's Transfers tab."""
    require(type(number) is int and 0<number<2**64,"invalid packet sequence")
    src,dst=selected["source"],selected["destination"]
    route=src["channel"],dst["channel"],number,legacy
    source=Channel(src)
    require(source.read("commitments",source.end,number),
            "no live packet commitment at the confirmed source height")
    send,_=events.locate(src,source.sent(number),"send_packet",*route)
    ack=None
    if acknowledgement:
        dest=Channel(dst)
        ack,attrs=events.locate(dst,dest.receipt(number),"write_acknowledgement",*route)
        raw=un64(events.payload(attrs,"packet_ack"))
        require(hashlib.sha256(raw).digest()==dest.read("acks",dest.end,number),
                "acknowledgement does not match the destination commitment")
    return dict(source_id=src["id"],channel=src["channel"],sequence=str(number),packet=send,ack=ack)


def delivery(selected, sequence=None):
    """Identify a completed plain ICS-20 transfer without a transaction index."""
    src,dst=selected["source"],selected["destination"]
    source,dest=Channel(src),Channel(dst)
    last=source.next_send(source.end)-1
    if sequence is not None:
        require(0<sequence<=last, "packet sequence outside the confirmed range")
    choices=[sequence] if sequence is not None else range(last,max(0,last-3),-1)
    # Success for a plain synchronous ICS-20 transfer. The Rust audit
    # still verifies both packet bodies and the actual bank credit.
    success=hashlib.sha256(b'{"result":"AQ=="}').digest()
    for number in choices:
        if source.read("commitments",source.end,number) or dest.read("acks",dest.end,number)!=success:
            continue
        sent=source.sent(number)
        _,attrs=events.locate(src,sent,"send_packet",src["channel"],dst["channel"],number)
        data=json.loads(un64(events.payload(attrs,"packet_data")))
        if data.get("memo") or not data.get("receiver","").startswith(dst["hrp"]+"1"):
            continue
        ack=source.removed(number,sent)
        received=dest.receipt(number)
        return [str(src["id"]),src["channel"],dst["channel"],str(number),str(sent),str(received),str(ack)]
    raise ValueError("no recent plain completed packet among the selected sequences")
