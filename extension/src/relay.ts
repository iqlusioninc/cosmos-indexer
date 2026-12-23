// Classic IBC channel v1. Signing is delegated to a user-selected offline
// signer. The popup can also review a signed TxRaw returned as base64.
import {Reader,variable,check,hex} from "./wire.ts";
import {rawAddress} from "./key.ts";
import type {Client,Delivery} from "./client.ts";
import type {Portfolio} from "./portfolio.ts";
import type {CrossChainJourney,TxResult} from "./schema.ts";

const text=new TextEncoder();
const utf8=new TextDecoder("utf8",{fatal:true});
const prefix="/ibc.core.channel.v1.";
type Height={revision_number:string;revision_height:string};
type Packet={sequence:string;source_port:string;source_channel:string;destination_port:string;
  destination_channel:string;data:string;timeout_height:Height;timeout_timestamp:string};
export interface RelayPlan {
  chain_id:number; network:string;
  fee?:{amount:string;denom:string;gas_limit:string};
  message:{
    "@type":string; packet:Packet; proof_height:Height; signer:string;
    proof_commitment?:string; proof_acked?:string; proof_unreceived?:string;
    acknowledgement?:string; next_sequence_recv?:string;
  };
}

// A wallet export contains only locators. Local tools select trusted nodes
// and verify whether a particular action is currently possible.
export function packetReference(j:CrossChainJourney) {
  if(j.ibc_acknowledged || !j.ibc_send_height || !/^[0-9a-f]{64}$/i.test(j.ibc_send_tx))return;
  const id=/^ibc\/([1-9]\d{0,4})\/transfer\/(channel-(?:0|[1-9]\d{0,19}))\/([1-9]\d{0,19})$/
    .exec(new TextDecoder().decode(j.ibc_id));
  if(!id || Number(id[1])>65535 || BigInt(id[3])>=1n<<64n)return;
  const ack=j.ibc_ack_height && /^[0-9a-f]{64}$/i.test(j.ibc_ack_tx)?
    {height:String(j.ibc_ack_height),hash:j.ibc_ack_tx}:null;
  if(ack?!["COMPLETED","AWAITING_REFUND"].includes(j.stage):j.stage!=="IBC_IN_FLIGHT")return;
  return {
    source_id:Number(id[1]),channel:id[2],sequence:id[3],
    packet:{height:String(j.ibc_send_height),hash:j.ibc_send_tx},ack
  };
}

function integer(value:string){
  check(typeof value==="string" && /^(0|[1-9]\d{0,19})$/.test(value) && BigInt(value)<(1n<<64n),"Invalid uint64");
  return BigInt(value);
}
export function fromBase64(s?:string){
  check(s && s.length<=350000 && s.length%4===0 && /^[A-Za-z0-9+/]+=*$/.test(s),"Invalid base64");
  return Uint8Array.from(atob(s),c=>c.charCodeAt(0));
}
function join(...parts:Uint8Array[]){
  const out=new Uint8Array(parts.reduce((n,b)=>n+b.length,0));
  let pos=0;for(const b of parts){out.set(b,pos);pos+=b.length;}
  return out;
}
function blob(tag:number,value:string|Uint8Array){
  const b=typeof value==="string"?text.encode(value):value;
  return join(Uint8Array.from([...variable(BigInt(tag*8+2)),...variable(BigInt(b.length))]),b);
}
function num(tag:number,value:bigint){
  return value?Uint8Array.from([...variable(BigInt(tag*8)),...variable(value)]):new Uint8Array();
}
function height(h:Height){return join(num(1,integer(h.revision_number)),num(2,integer(h.revision_height)));}

export function ibcBody(plan:RelayPlan):Uint8Array{
  const m=plan.message,p=m.packet;
  check(Number.isInteger(plan.chain_id) && plan.chain_id>0 && plan.chain_id<=65535 && /^[A-Za-z0-9._-]{1,128}$/.test(plan.network),"Invalid route");
  check(p.source_port==="transfer" && p.destination_port==="transfer","Only ICS-20 is supported");
  for(const channel of [p.source_channel,p.destination_channel])check(/^channel-(0|[1-9]\d*)$/.test(channel),"Invalid channel");
  check(integer(p.sequence)>0n && integer(m.proof_height.revision_height)>0n,"Missing packet sequence or proof height");
  check(integer(p.timeout_timestamp)>0n || integer(p.timeout_height.revision_height)>0n,"Missing packet timeout");
  check(!/^(0x)?[0-9a-f]{40,64}$/i.test(m.signer),"Expected a Bech32 signer");
  rawAddress(m.signer);
  const packet=join(num(1,integer(p.sequence)),blob(2,p.source_port),blob(3,p.source_channel),
    blob(4,p.destination_port),blob(5,p.destination_channel),blob(6,fromBase64(p.data)),
    blob(7,height(p.timeout_height)),num(8,integer(p.timeout_timestamp)));
  let value;
  switch(m["@type"]){
    case prefix+"MsgRecvPacket":
      value=join(blob(1,packet),blob(2,fromBase64(m.proof_commitment)),blob(3,height(m.proof_height)),blob(4,m.signer));
      break;
    case prefix+"MsgAcknowledgement":
      value=join(blob(1,packet),blob(2,fromBase64(m.acknowledgement)),blob(3,fromBase64(m.proof_acked)),
        blob(4,height(m.proof_height)),blob(5,m.signer));
      break;
    case prefix+"MsgTimeout":
      check(m.next_sequence_recv===p.sequence,"Invalid unordered timeout sequence");
      value=join(blob(1,packet),blob(2,fromBase64(m.proof_unreceived)),blob(3,height(m.proof_height)),
        num(4,integer(m.next_sequence_recv)),blob(5,m.signer));
      break;
    default:throw new Error("Unsupported relay action");
  }
  return blob(1,join(blob(1,m["@type"]),blob(2,value)));
}

function unpack(bytes:Uint8Array,allowed:number[]){
  const r=new Reader(bytes);
  const fields=new Map<number,Uint8Array|bigint>();
  while(r.more){
    const tag=Number(r.integer());
    check(tag>0 && tag<=0xffffffff && allowed.includes(tag>>>3) && !fields.has(tag>>>3),"Unexpected or repeated transaction field");
    check((tag&7)===2 || (tag&7)===0,"Invalid transaction field");
    fields.set(tag>>>3,(tag&7)===2?r.field():r.integer());
  }
  return {
    bytes(n:number){
      const x=fields.get(n);check(x instanceof Uint8Array,"Missing transaction bytes");return x;
    },
    num(n:number){
      const x=fields.get(n)??0n;check(typeof x==="bigint","Invalid transaction number");return x;
    }
  };
}

function reviewAuth(auth:Uint8Array,expected?:RelayPlan["fee"]){
  const info=unpack(auth,[1,2]);
  const signer=unpack(info.bytes(1),[1,2,3]);
  const mode=unpack(unpack(signer.bytes(2),[1]).bytes(1),[1]);
  check(mode.num(1)===1n,"Require one DIRECT signature");
  const fee=unpack(info.bytes(2),[1,2]);
  const coin=unpack(fee.bytes(1),[1,2]);
  const amount=utf8.decode(coin.bytes(2)),denom=utf8.decode(coin.bytes(1));
  check(/^(0|[1-9]\d{0,38})$/.test(amount) && /^[a-zA-Z0-9/._:-]{1,128}$/.test(denom),"Unreadable fee");
  check(fee.num(2)>0n,"Missing gas limit");
  if(expected!==undefined){
    check(expected && expected.amount===amount && expected.denom===denom &&
      integer(expected.gas_limit)===fee.num(2),"Fee or gas limit differs from reviewed plan");
  }
  return {amount,denom,gas:fee.num(2),sequence:signer.num(3)};
}

// SDK simulation consumes signature gas but skips verification. Rebuild the
// single-signer TxRaw so its real signature never reaches the simulation RPC.
export function forSimulation(bytes:Uint8Array){
  const raw=unpack(bytes,[1,2,3]);
  const length=raw.bytes(3).length;
  check([64,65].includes(length),"Invalid signature size");
  return join(blob(1,raw.bytes(1)),blob(2,raw.bytes(2)),blob(3,new Uint8Array(length)));
}

export function reviewSigned(plan:RelayPlan,bytes:Uint8Array){
  const raw=unpack(bytes,[1,2,3]);
  check(hex(raw.bytes(1))===hex(ibcBody(plan)),"Signed body differs from reviewed packet");
  check([64,65].includes(raw.bytes(3).length) && raw.bytes(3).some(n=>n!==0),"Invalid signature");
  return reviewAuth(raw.bytes(2),plan.fee);
}

export type Signer=(signer:string,doc:{bodyBytes:Uint8Array;authInfoBytes:Uint8Array;
  chainId:string;accountNumber:bigint})=>Promise<Uint8Array>;
export async function signRelay(plan:RelayPlan,authInfo:Uint8Array,accountNumber:bigint,sign:Signer){
  check(accountNumber>=0n && accountNumber<1n<<64n,"Invalid account number");
  authInfo=authInfo.slice();
  reviewAuth(authInfo,plan.fee);
  const body=ibcBody(plan);
  const signature=await sign(plan.message.signer,{bodyBytes:body.slice(),authInfoBytes:authInfo.slice(),
    chainId:plan.network,accountNumber});
  const raw=join(blob(1,body),blob(2,authInfo),blob(3,signature));
  reviewSigned(plan,raw);
  return raw;
}

// Optimistic overlays never mutate the confirmed IndexedDB snapshot. An
// unsuccessful CheckTx, observed hash, or expiry removes the overlay.
export async function transactionHash(tx:Uint8Array) {
  return hex(new Uint8Array(await crypto.subtle.digest("SHA-256",Uint8Array.from(tx))));
}
export class RejectedTransaction extends Error {}
export class Pending {
  records=new Map<string,{chain:number;effects:Map<string,bigint>;until:number;receipt?:TxResult}>();
  async broadcast(client:Client,chain:number,tx:Uint8Array,effects:Map<string,bigint>,signal:AbortSignal,delivery:Delivery="fast"){
    const hash=await transactionHash(tx);
    signal.throwIfAborted();
    check(!this.records.has(hash),"Already pending");
    this.records.set(hash,{chain,effects:new Map(effects),until:Date.now()+90000});
    try{
      const result=await client.submit(chain,tx,false,signal,delivery);
      if(result.code!==0)throw new RejectedTransaction("CheckTx rejected this transaction (code "+result.code+")");
      const record=this.records.get(hash);
      if(record)record.receipt=result;
      return hash;
    }catch(e){this.records.delete(hash);throw e;}
  }
  reconcile(p:Portfolio,now=Date.now()){
    for(const head of p.history)for(const tx of head.entries){
      const hash=hex(tx.tx_hash);
      if(this.records.get(hash)?.chain===tx.chain_id)this.records.delete(hash);
    }
    for(const [hash,r] of this.records)if(now>=r.until)this.records.delete(hash);
  }
  estimate(id:string,confirmed:bigint){
    let value=confirmed;
    for(const r of this.records.values())if(r.until>Date.now())value+=r.effects.get(id)??0n;
    return value;
  }
}
