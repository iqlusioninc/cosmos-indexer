"""Check packet status or prepare a verified unsigned IBC transaction.

Only the operator's endpoint map chooses network locations. This program
cannot sign, broadcast or access a keyring.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import urllib.error

import events
import packet
import packet_state
import route
from address import decode
from storage import require, sync_directory


def positive(value):
    return (isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,19}", value)
            and int(value) < 2**64)


def reference(record):
    require(isinstance(record, dict) and set(record) == {"height", "hash"} and
            positive(record["height"]) and isinstance(record["hash"], str) and
            re.fullmatch("[a-fA-F0-9]{64}", record["hash"]), "missing or invalid packet reference")
    return int(record["height"]), record["hash"]


def wallet_route(record, endpoints, config):
    require(isinstance(record, dict) and set(record) == {"source_id","channel","sequence","packet","ack"} and
            type(record["source_id"]) is int and isinstance(record["channel"], str) and
            positive(record["sequence"]), "invalid wallet reference")
    send = reference(record["packet"])
    if record["ack"] is not None:
        reference(record["ack"])
    selected = route.select(*route.read_config(config),record["source_id"],record["channel"],endpoints)
    return selected, int(record["sequence"]), send


def packet_status(record, endpoints=None, legacy=False, config=route.CONFIG):
    selected, seq, send = wallet_route(record,endpoints,config)
    return packet_state.inspect_packet(selected,seq,send,legacy)


def show_status(observation):
    messages = {
        "send_unconfirmed":"Wait for the source to confirm the send.",
        "no_commitment":"Check the source transaction history for delivery or refund. No relay is suggested.",
        "waiting_for_ack":"The destination has received the packet. Wait for its acknowledgement.",
        "ack_available":"Use a fresh acknowledgement reference or --packet to prepare ack on the source.",
        "timeout_reached":"The destination reached the deadline. Check the timeout proof on the source.",
        "awaiting_delivery":"The packet is awaiting delivery. Check the receive proof on the destination."
    }
    print(json.dumps(dict(observation,guidance=messages[observation["state"]]),indent=2))


def prepare_plan(mode, record, signer, fee, gas, endpoints=None, legacy=False, config=route.CONFIG):
    require(mode in ("recv", "ack", "timeout"), "unknown relay action")
    packet.fee_amount(fee,gas)
    selected, seq, send = wallet_route(record,endpoints,config)
    channel = record["channel"]
    acknowledgement = reference(record["ack"]) if mode == "ack" else None
    src, dst = selected["source"], selected["destination"]
    signing = dst if mode == "recv" else src
    decode(signer, signing["hrp"])
    original = events.extract(src, *send, "send_packet", channel, seq, legacy)
    require(original["sequence"] == record["sequence"] and original["source_channel"] == channel and
            original["destination_channel"] == dst["channel"], "wallet reference and packet mismatch")
    raw_ack = (events.extract(dst, *acknowledgement, "write_acknowledgement", channel, seq, legacy)
               if acknowledgement else None)
    checked = packet.prepare(packet.Endpoint(src), packet.Endpoint(dst), original, mode, signer, raw_ack)
    require(checked["network"] == signing["network"] and checked["chain_id"] == signing["id"],
            "unexpected signing network")
    return packet.priced(checked, fee, gas)


def plan_relay(mode, record, signer, fee, gas, out, endpoints=None, legacy=False, config=route.CONFIG):
    require(not out.exists() and not out.is_symlink() and out.parent.is_dir(), "use a fresh output directory")
    review, unsigned = prepare_plan(mode,record,signer,fee,gas,endpoints,legacy,config)
    # Exclude endpoint maps, which may contain private RPC credentials.
    with TemporaryDirectory(dir=out.parent) as tmp:
        stage = Path(tmp)
        for name, value in (("plan.json", review), ("unsigned.json", unsigned)):
            with (stage / name).open("x") as file:
                json.dump(value, file, indent=2)
                file.write("\n")
                file.flush()
                os.fsync(file.fileno())
        sync_directory(stage)
        require(not out.exists() and not out.is_symlink(), "use a fresh output directory")
        stage.rename(out)
        sync_directory(out.parent)
    return review


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["status","recv","ack","timeout"],
                        help="status reads both chains without a signer or fee")
    selection = parser.add_mutually_exclusive_group(required=True)
    selection.add_argument("--journey", type=Path, help="packet references from Transfers")
    selection.add_argument("--packet", nargs=3, metavar=("SOURCE_ID","CHANNEL","SEQUENCE"),
                           help="locate a recent packet from channel state without a transaction index")
    parser.add_argument("--signer", help="public relayer address on the signing chain")
    parser.add_argument("--fee", help="one base-unit coin such as 2500uatom")
    parser.add_argument("--gas-limit", type=int)
    parser.add_argument("--out", type=Path, help="new private directory under an existing parent")
    parser.add_argument("--endpoints", type=Path, help="trusted local JSON map of networks to rpc and rest")
    parser.add_argument("--config", type=Path, default=route.CONFIG,
                        help="trusted local directory with chains.json and routes.json")
    parser.add_argument("--legacy", action="store_true", help="base64 Comet event attributes on both chains")
    args = parser.parse_args()
    plan_args = (args.signer,args.fee,args.gas_limit,args.out)
    if args.action=="status":
        if any(field is not None for field in plan_args):
            parser.error("status accepts no signer, fees, gas or output directory")
    elif any(field is None for field in plan_args):
        parser.error("plans require --signer, --fee, --gas-limit and --out")
    try:
        end = json.loads(args.endpoints.read_bytes()) if args.endpoints else None
        require(not args.endpoints or isinstance(end, dict), "invalid trusted endpoint map")
        if args.journey:
            require(args.journey.stat().st_size <= 8192, "oversized packet reference")
            record=json.loads(args.journey.read_bytes())
            if args.action=="status":
                show_status(packet_status(record,end,args.legacy,args.config))
                return
        else:
            chain,channel,seq = args.packet
            require(positive(chain) and positive(seq),"expected a positive chain ID and packet sequence")
            selected = route.select(*route.read_config(args.config),int(chain),channel,end)
            if args.action=="status":
                show_status(packet_state.inspect_packet(selected,int(seq),legacy=args.legacy))
                return
            record=packet_state.reference(selected,int(seq),args.action=="ack",args.legacy)
        review = plan_relay(args.action, record, args.signer, args.fee,
                            args.gas_limit, args.out, end, args.legacy, args.config)
    except packet_state.RpcError as exc:
        parser.error(str(exc))
    except urllib.error.HTTPError as exc:
        parser.error(f"gateway returned HTTP {exc.code}. Check the packet and client state.")
    except urllib.error.URLError:
        parser.error("cannot reach a trusted endpoint")
    except subprocess.CalledProcessError:
        parser.error("ICS-23 proof verification failed")
    except FileNotFoundError as exc:
        parser.error(f"missing file or verifier {exc.filename}")
    except (TypeError, KeyError, IndexError, OverflowError):
        parser.error("invalid references or an unexpected node response")
    except ValueError as exc:
        parser.error(str(exc))
    print(f'Prepared {args.action} for {review["network"]} in {args.out}. Review both files before signing.')


if __name__ == "__main__":
    main()
