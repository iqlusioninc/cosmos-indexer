"""Convert one trusted SDK export or raw module KV dump to a sealed seed stream.

Input tips are independently verified node metadata. Each run stages and orders
records in a temporary SQLite database so exports need not fit in memory.
"""
import argparse
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import sys
import tempfile

from address import decode, encode
from packet import timestamp_ns
import seed_authority
from seed_authority import number, blob, prefixed
from storage import canonical, require

MODULES = {
    "bank": ("balances",),
    "distribution": ("validator_historical_rewards", "validator_current_rewards",
                     "delegator_starting_infos", "validator_slash_events"),
    "staking": ("validators", "delegations", "unbonding_delegations", "redelegations"),
}


def decimal(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9]{1,78}(?:\.[0-9]{1,18})?", value),
            "invalid SDK decimal")
    whole, _, fraction = value.partition(".")
    return str(int(whole + fraction.ljust(18, "0")))


def dydx_record(item, chain):
    # The subaccount ID is its protobuf state key. The fork writes quantums
    # as signed math/big.Int gob bytes, while its JSON exporter uses strings.
    ident = item["id"]
    decode(ident["owner"], chain["hrp"])
    index = ident.get("number", 0)
    require(type(index) is int and 0 <= index < 2**32, "invalid subaccount number")
    key = blob(1, ident["owner"]) + (number(2, index) if index else b"")
    value = bytearray(blob(1, key))
    for position in item.get("asset_positions") or []:
        asset = position.get("asset_id", 0)
        require(type(asset) is int and 0 <= asset < 2**32 and str(asset) in chain["assets"],
                "unknown dYdX asset")
        q = position["quantums"]
        require(isinstance(q, str) and re.fullmatch(r"0|-?[1-9][0-9]{0,38}", q),
                "expected signed integer quantums")
        magnitude = abs(int(q))
        require(magnitude < 2**128, "dYdX collateral overflow")
        encoded = bytes([3 if q.startswith("-") else 2]) + magnitude.to_bytes((magnitude.bit_length()+7)//8)
        value.extend(blob(2, (number(1, asset) if asset else b"") + blob(2, encoded)))
    return "subaccounts", b"SA:" + key, bytes(value)


def injective_record(item, chain):
    account = item["subaccount_id"].removeprefix("0x")
    require(re.fullmatch("[0-9a-fA-F]{64}", account), "invalid Injective subaccount ID")
    denom = item["denom"].encode("ascii")
    prefix = bytes.fromhex(chain["deposit_prefix"])
    require(prefix and 1 <= len(denom) <= 256, "invalid exchange balance key")
    key = prefix + bytes.fromhex(account) + denom
    deposit = item["deposits"]
    available = decimal(deposit["available_balance"])
    total = decimal(deposit["total_balance"])
    require(int(available) <= int(total) < 2**256, "invalid exchange balance")
    return "exchange", key, blob(1, available) + blob(2, total)


def sdk_records(kind, item, chain):
    def addr(key, val=False):
        return prefixed(decode(item[key], chain["hrp"] + ("valoper" if val else "")))

    def coins(values):
        return b"".join(blob(1, blob(1, c["denom"]) + blob(2, decimal(c["amount"])))
                        for c in values)

    if kind in seed_authority.PATHS:
        yield seed_authority.record(kind, item, chain["hrp"])
    elif kind == "deposits":
        yield injective_record(item, chain)
    elif kind == "subaccounts":
        yield dydx_record(item, chain)
    elif kind == "balances":
        owner = addr("address")
        for c in item["coins"]:
            yield "bank", b"\x02" + owner + c["denom"].encode("ascii"), c["amount"].encode("ascii")
    elif kind == "validators":
        rate = item["commission"]["commission_rates"]["rate"]
        value = blob(5, item["tokens"]) + blob(6, decimal(item["delegator_shares"]))
        yield "staking", b"\x21" + addr("operator_address", True), value + blob(10, blob(1, blob(1, decimal(rate))))
    elif kind == "delegations":
        key = b"\x31" + addr("delegator_address") + addr("validator_address", True)
        yield "staking", key, blob(3, decimal(item["shares"]))
    elif kind in ("unbonding_delegations", "redelegations"):
        unbond = kind == "unbonding_delegations"
        key = (b"\x32" if unbond else b"\x34") + addr("delegator_address")
        if unbond:
            key += addr("validator_address", True)
        else:
            key += addr("validator_src_address", True) + addr("validator_dst_address", True)
        value = bytearray()
        for e in item["entries"]:
            seconds, nanos = divmod(timestamp_ns(e["completion_time"]), 10**9)
            entry = number(1, e["creation_height"]) + blob(2, number(1,seconds) + number(2,nanos))
            entry += blob(4, e["balance"] if unbond else decimal(e["shares_dst"]))
            entry += number(5, e.get("unbonding_id",0))
            value.extend(blob(3 if unbond else 4, entry))
        yield "staking", key, bytes(value)
    elif kind == "validator_current_rewards":
        row = item["rewards"]
        value = coins(row.get("rewards") or []) + number(2, row["period"])
        yield "distribution", b"\x06"+addr("validator_address",True), value
    elif kind == "validator_historical_rewards":
        row = item["rewards"]
        value = coins(row.get("cumulative_reward_ratio") or []) + number(2,row.get("reference_count",0))
        key = b"\x05" + addr("validator_address",True) + int(item["period"]).to_bytes(8, "little")
        yield "distribution", key, value
    elif kind == "delegator_starting_infos":
        row = item["starting_info"]
        value = number(1,row["previous_period"]) + blob(2,decimal(row["stake"])) + number(3,row["height"])
        yield "distribution", b"\x04"+addr("validator_address",True)+addr("delegator_address"), value
    elif kind == "validator_slash_events":
        row = item["validator_slash_event"]
        key = b"\x08" + addr("validator_address",True) + int(item["height"]).to_bytes(8,"big")
        key += int(item["period"]).to_bytes(8,"big")
        yield "distribution", key, number(1,row["validator_period"]) + blob(2,decimal(row["fraction"]))
    else:
        raise ValueError("unsupported SDK export")


def sdk_rows(path, chain, tip):
    require(chain["adapter"] in ("adr038", "comet", "dydx", "injective"), "unknown module adapter")
    paths = {f"app_state.{m}.{part}.item":part for m, parts in MODULES.items()
             if m=="bank" or chain["adapter"] != "comet" or chain.get("comet_staking") for part in parts}
    custom = {"dydx": ("subaccounts.subaccounts", "subaccounts"),
              "injective": ("exchange.balances", "deposits")}.get(chain["adapter"])
    custom_path = "app_state." + custom[0] if custom else None
    custom_seen = False
    required = {"app_state." + seed_authority.PATHS[m]:m for m in chain.get("authority", [])}
    paths.update({p+".item":m for p,m in required.items()})
    if custom:
        paths[custom_path + ".item"] = custom[1]
    if path.stat().st_size < (16 << 20):
        fields=json.loads(path.read_bytes())
        for prefix,kind in paths.items():
            _, module, field, _ = prefix.split(".")
            rows=fields["app_state"].get(module,{}).get(field)
            if isinstance(rows, list):
                required.pop(prefix[:-5], None)
            if custom and kind == custom[1]:
                custom_seen = isinstance(rows, list)
            for item in rows or []:
                yield from sdk_records(kind,item,chain)
    else:
        import ijson
        fields={}
        with path.open("rb") as file:
            it=ijson.parse(file)
            for prefix,event,value in it:
                if event == "start_array":
                    required.pop(prefix, None)
                if prefix == custom_path and event == "start_array":
                    custom_seen = True
                if prefix in ("chain_id","initial_height"):
                    fields[prefix]=value
                if prefix in paths and event=="start_map":
                    builder=ijson.ObjectBuilder()
                    builder.event(event,value)
                    for sub,kind,part in it:
                        builder.event(kind,part)
                        if sub==prefix and kind=="end_map":
                            break
                    yield from sdk_records(paths[prefix],builder.value,chain)
    require(not required, "missing authority export arrays " + ", ".join(required))
    if custom:
        require(custom_seen, "missing " + custom[1] + " export")
    require(fields["chain_id"]==chain["network"] and int(fields["initial_height"])==tip["height"]+1,
            "expected a matching non-zero-height SDK export at H with initial_height H+1")


def raw_rows(path, modules=()):
    complete = False
    with path.open() as data:
        for line in data:
            require(not complete, "data after authority capture seal")
            row=json.loads(line)
            if set(row) == {"authority_modules"}:
                require(row["authority_modules"] == list(modules), "wrong authority modules in KV dump")
                complete = True
                continue
            require(not row.get("delete"),"seed must contain live entries")
            yield row["store"],bytes.fromhex(row["key"]),bytes.fromhex(row["value"])
    require(not modules or complete, "KV dump missing final authority_modules record")


def ordering(store, key, modules=()):
    # Distribution history must be available before the first delegation read.
    if seed_authority.PREFIXES.get((store, key[0])) in modules:
        return 9
    if store=="distribution":
        return {5:1, 8:2, 6:3, 4:5}.get(key[0])
    if store=="staking":
        return {0x21:4,0x31:6,0x32:6,0x34:6}.get(key[0])
    if store=="bank" and key[0]==2:
        return 7
    if store in {"exchange","subaccounts"}:
        return 8
    return None


def convert(chain,tip,input_path,fmt,output,chunk=2000,contracts=None):
    require(chain.get("enabled") and 1<=chunk<=20000, "check profile and chunk size")
    require(set(tip)=={"network","chain_id","height","time_ms","hash"} and
            chain["network"]==tip["network"] and chain["id"]==tip["chain_id"] and
            tip["height"]>0 and tip["time_ms"]>0 and len(bytes.fromhex(tip["hash"]))==32,
            "network or block header mismatch")
    require(bool(contracts)==bool(chain.get("contracts")), "contract export must match registry")
    require(fmt in ("sdk","kv"),"unknown format")
    require(fmt=="sdk" or chain["adapter"] != "comet","use SDK bank export for Comet fallback")
    modules = chain.get("authority", [])
    require(isinstance(modules, list) and modules == sorted(set(modules))
            and set(modules) <= seed_authority.PATHS.keys(), "invalid authority scope")
    count=0
    digest=hashlib.sha256()
    def emit(**fields):
        nonlocal count
        if modules:
            fields["authority_modules"] = modules
        line=canonical(dict(type="block",**tip,**fields))+b"\n"
        output.write(line)
        digest.update(line)
        count+=1
    rows = sdk_rows(input_path, chain, tip) if fmt=="sdk" else raw_rows(input_path, modules)
    with tempfile.TemporaryDirectory() as tmp, closing(sqlite3.connect(Path(tmp)/"state")) as db:
        # All writes are to a disposable sort file, never the source snapshot.
        db.execute("PRAGMA journal_mode=OFF")
        db.execute("CREATE TABLE state (priority INTEGER, store TEXT, key BLOB, value BLOB,"
                   "PRIMARY KEY(priority,store,key)) WITHOUT ROWID")
        active=Counter()
        for store,key,value in rows:
            require(key,"empty store key")
            order=ordering(store,key,modules)
            if order is None:
                continue
            db.execute("INSERT INTO state VALUES(?,?,?,?)",(order,store,key,value))
            if order != 9:
                active[store]+=1
            elif store == "acc":
                active["acc"]+=1
        require("auth" not in modules or active["acc"] > 0, "missing auth accounts in export")
        require(active["bank"]>0, "no bank balances in export")
        if chain["adapter"] != "comet" or chain.get("comet_staking"):
            require(active["staking"]>0 and active["distribution"]>0,"missing staking or distribution records")
        for adapter,module in [("dydx","subaccounts"),("injective","exchange")]:
            if chain["adapter"]==adapter and fmt=="kv":
                require(active[module]>0,"missing custom module records")
        db.commit()
        if chain["adapter"] == "comet":
            # Every address needs one complete bank map in fallback mode.
            # Reuse the canonical addresses from a second, sequential pass.
            bank={}
            for (key,value) in db.execute("SELECT key,value FROM state WHERE store='bank' ORDER BY key"):
                size=key[1]
                require(size in (20,32) and len(key)>2+size,"malformed bank address")
                raw=key[2:2+size]
                if len(bank)>=chunk and raw not in bank:
                    emit(bank={encode(chain["hrp"],k):v for k,v in bank.items()})
                    bank={}
                bank.setdefault(raw,{})[key[2+size:].decode("ascii")]=value.decode("ascii")
            if bank:
                emit(bank={encode(chain["hrp"],k):v for k,v in bank.items()})
        if chain["adapter"] != "comet" or chain.get("comet_staking") or modules:
            changes=[]
            where = " WHERE store != 'bank'" if chain["adapter"] == "comet" else ""
            for store,key,value in db.execute("SELECT store,key,value FROM state"+where+" ORDER BY priority,store,key"):
                changes.append(dict(store=store,key=key.hex(),value=value.hex()))
                if len(changes)>=chunk:
                    emit(changes=changes)
                    changes=[]
            if changes:
                emit(changes=changes)
        if contracts:
            db.execute("CREATE TABLE holdings (contract TEXT,owner BLOB,PRIMARY KEY(contract,owner))")
            balances=[]
            with contracts.open() as entries:
                for line in entries:
                    row=json.loads(line)
                    require(row["height"]==tip["height"] and row["contract"] in chain["contracts"],
                            "unknown initial contract balance")
                    owner=decode(row["owner"],chain["hrp"])
                    db.execute("INSERT INTO holdings VALUES(?,?)",(row["contract"],owner))
                    balances.append(row)
                    if len(balances)>=chunk:
                        emit(contracts=balances)
                        balances=[]
            if balances:
                emit(contracts=balances)
    output.write(canonical(dict(complete_chain=chain["id"],chunks=count,sha256=digest.hexdigest()))+b"\n")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("registry",type=argparse.FileType())
    parser.add_argument("tip",type=argparse.FileType(),help="trusted identity, height, time and block hash")
    parser.add_argument("input",type=Path)
    parser.add_argument("--format",choices=["kv","sdk"],required=True)
    parser.add_argument("--chunk",type=int,default=2000)
    parser.add_argument("--contracts",type=Path,help="height-pinned contract balances in JSONL")
    parser.add_argument("--sha256",help="expected SHA-256 of the input export")
    args=parser.parse_args()
    if args.sha256:
        with args.input.open("rb") as file:
            require(hashlib.file_digest(file,"sha256").hexdigest()==args.sha256,"unexpected export digest")
    tip=json.load(args.tip)
    profiles=[c for c in json.load(args.registry)["chains"] if c["id"]==tip["chain_id"]]
    require(len(profiles)==1,"unknown profile")
    convert(profiles[0],tip,args.input,args.format,sys.stdout.buffer,args.chunk,args.contracts)
