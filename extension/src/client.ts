import { check,decode,encode,hex } from "./wire.ts";
import { patch,type Portfolio } from "./portfolio.ts";
import { forSimulation,fromBase64 } from "./relay.ts";
import { Readers, StaleRead } from "./readers.ts";
import {authorityRequest,checkAuthority,signingKey,type AuthorityQuery,type KeyQuery} from "./authority.ts";
import type { Cache } from "./cache.ts";
import type { DenomMeta,SyncRequest,SyncResponse } from "./schema.ts";

export interface Config {
  api:string;
  backup?:string;
  cdn:string;
  auth:string;
  proofs:boolean;
  relayHost?:boolean;
  chains:Record<number,{network:string;hrp:string;coin:number;channels?:Record<string,number>}>;
}

export type Authorize=(scope:"read"|"relay")=>Promise<Record<string,string>>;

const deliveryModes={sentry:0,fast:1,reliable:2,proposer:3} as const;
export type Delivery=keyof typeof deliveryModes;

export async function bytes(response:Response,limit=8*1024*1024):Promise<Uint8Array>{
  check(response.ok && response.body,"HTTP "+response.status);
  const reader=response.body.getReader();
  const pieces:Uint8Array[]=[];
  let length=0;
  try{
    while(true){
      const {done,value}=await reader.read();
      if(done)break;
      length+=value.length;
      check(length<=limit,"Oversized response");
      pieces.push(value);
    }
  }finally{await reader.cancel().catch(()=>{});}
  const output=new Uint8Array(length);
  let pos=0;
  for(const piece of pieces){output.set(piece,pos);pos+=piece.length;}
  return output;
}

async function* events(response:Response,idleMs:number){
  check(response.ok && response.body && response.headers.get("content-type")?.startsWith("text/event-stream"),
    "Live updates unavailable");
  const reader=response.body.pipeThrough(new TextDecoderStream()).getReader();
  let pending="",event="",data="";
  try{
    while(true){
      // Keep-alive comments also reset this timer. A half-open connection
      // must not leave an indefinitely stale "Synced" badge in the popup.
      let timer:ReturnType<typeof setTimeout>|undefined;
      const deadline=new Promise<never>((_,reject)=>{
        timer=setTimeout(()=>reject(new Error("Live stream timed out")),idleMs);
      });
      const {done,value}=await Promise.race([reader.read(),deadline]).finally(()=>clearTimeout(timer));
      if(done)return;
      pending+=value;
      let index;
      while((index=pending.indexOf("\n"))>=0){
        const line=pending.slice(0,index).trimEnd();
        pending=pending.slice(index+1);
        if(!line){
          if(event && data)yield {event,data};
          data="";event="";
        }else if(line.startsWith("event:")){check(line.length<64,"Invalid event");event=line.slice(6).trim();}
        else if(line.startsWith("data:")){
          check(!data && line.length<4096,"Invalid event data");
          data=line.slice(5).trim();
        }
      }
      check(pending.length<4096,"Malformed SSE line");
    }
  }finally{await reader.cancel().catch(()=>{});}
}

export async function* invalidations(response:Response,idleMs=6000):AsyncGenerator<bigint>{
  for await(const {event,data} of events(response,idleMs)){
    if(event!=="sync")continue;
    check(/^\d{1,20}$/.test(data),"Invalid stream cursor");
    const seq=BigInt(data);
    if(seq>0n)yield seq;
  }
}

export function pause(ms:number,signal:AbortSignal):Promise<void>{
  return new Promise(resolve=>{
    const timer=setTimeout(done,ms);
    function done(){clearTimeout(timer);signal.removeEventListener("abort",done);resolve();}
    if(signal.aborted)done();else signal.addEventListener("abort",done,{once:true});
  });
}

function trimmed(p:Portfolio):Portfolio{
  const meta=new Map<number,DenomMeta>();
  for(const rows of [p.balances,p.margin,p.staking]){
    for(const entry of rows.values()){
      const id=entry.value.denom_id;
      const d=p.metadata.get(id);
      if(d)meta.set(id,d);
    }
  }
  return {...p,metadata:meta};
}

export class Client {
  config:Config;
  cache:Cache;
  auth:Authorize;
  request:typeof fetch;
  private readers:Readers;
  constructor(config:Config,cache:Cache,auth:Authorize=async()=>({}),request:typeof fetch=fetch){
    this.config=config;
    this.cache=cache;
    this.auth=auth;
    // Window.fetch rejects calls with a Client instance as the receiver.
    this.request=request.bind(globalThis);
    this.readers=new Readers(config.api,config.backup,this.request);
  }

  private payload(p:Portfolio){
    const inline=p.metadata.size<=128;
    const known=inline && p.dictionary?[...p.metadata.keys()].sort((a,b)=>a-b):[];
    const request:SyncRequest={addr_keys:p.profile.keys,known_global_seq:p.seq,known_denom_dict_ver:p.dictionary,
      include_authority:!!p.profile.includeAuthority,
      known_authority_seq:p.profile.includeAuthority?p.authority?.global_seq??0n:0n,
      include_history:true,include_journeys:true,include_tips:false,include_denoms:inline,known_denom_ids:known};
    return encode("SyncRequest",request);
  }

  private async privateRead(p:Portfolio,signal:AbortSignal){
    check(!p.profile.includeAuthority,"Permissions require exact-key mode");
    const headers=await this.auth("read");
    const reads=await Promise.all(p.profile.keys.map(async key=>{
      const prefix=hex(key).slice(0,5);
      const bucket=await this.readers.read("/v1/bucket/"+prefix,undefined,headers,signal,async response=>{
        const result=decode("BucketResponse",await bytes(response));
        if(result.global_seq<(p.prefixSeq?.get(hex(key))??p.seq))
          throw new StaleRead("Prefix group behind local cache");
        return result;
      });
      check(bucket.addr_keys.length>=5 && bucket.addr_keys.length<=64 &&
        bucket.addr_keys.length===bucket.accounts.length &&
        new Set(bucket.addr_keys.map(hex)).size===bucket.addr_keys.length &&
        bucket.addr_keys.every(k=>k.length===16 && hex(k).startsWith(prefix)),"Insufficient prefix group");
      const i=bucket.addr_keys.findIndex(addr=>hex(addr)===hex(key));
      check(i>=0,"Account unavailable in prefix group");
      const r=bucket.accounts[i];
      check(r.status===2 && r.global_seq===bucket.global_seq && r.chains.every(c=>hex(c.addr_key)===hex(key)),
        "Incorrect bucket owner");
      check(!r.authority_unchanged && !r.authority.length && !r.denoms_current && !r.denoms.length && !r.history.length && !r.active_journeys.length && !r.recent_journeys.length && !r.val_rates.length &&
        r.chains.every(c=>!c.staking.length && !c.subaccounts.length),"Unexpected private response");
      return r;
    }));
    const first=reads[0];
    check(reads.every(r=>r.denom_dict_ver===first.denom_dict_ver),"Mixed dictionary versions");
    return {...first,chains:reads.flatMap(r=>r.chains),
      prefixSeq:new Map(reads.map((r,i)=>[hex(p.profile.keys[i]),r.global_seq])),
      degraded_chains:[...new Set(reads.flatMap(r=>r.degraded_chains))],
      global_seq:reads.reduce((n,r)=>n<r.global_seq?n:r.global_seq,first.global_seq)};
  }

  private async metadata(p:Portfolio,r:SyncResponse,signal:AbortSignal){
    const version=r.denom_dict_ver;
    if(r.denoms_current){
      check(!p.profile.privateMode && p.metadata.size<=128 && version>0 && version>=p.dictionary &&
            r.status!==0 && r.denoms.length<=2048,"Unexpected portfolio metadata");
      if(!r.denoms.length)return p.metadata;
      const view=new Map(p.metadata);
      let previous=0;
      for(const entry of r.denoms){
        const old=view.get(entry.denom_id);
        check(entry.denom_id>previous && entry.decimals<=38 && entry.chain_id>0 &&
              entry.chain_id<=65535 && entry.raw_denom.length>0 && entry.raw_denom.length<=256 &&
              entry.symbol.length<=128 && entry.ibc_trace.length<=4096,"Invalid portfolio metadata");
        check(!old || (version!==p.dictionary && entry.chain_id===old.chain_id &&
              entry.raw_denom===old.raw_denom && entry.decimals===old.decimals),"Asset identity changed");
        previous=entry.denom_id;
        view.set(entry.denom_id,entry);
      }
      return view;
    }
    check(!r.denoms.length,"Incomplete portfolio metadata");
    if(p.dictionary===version && !r.chains.some(c=>
      [...c.balances,...c.staking,...c.subaccounts].some(x=>!p.metadata.has(x.denom_id))))return p.metadata;
    if(!version)return new Map<number,DenomMeta>();
    const cached=await this.cache.dictionary(p.profile.network,version);
    if(cached)return cached;
    const response=await this.request(this.config.cdn+"/denoms/v"+version+".pb",
      {signal:AbortSignal.any([signal,AbortSignal.timeout(10000)]),credentials:"omit",redirect:"error"});
    const dict=decode("DenomDictionary",await bytes(response));
    check(dict.version===version && dict.entries.every((e,i)=>e.denom_id===i+1 && e.decimals<=38),
          "Invalid denomination dictionary");
    return new Map(dict.entries.map(e=>[e.denom_id,e]));
  }

  async sync(p:Portfolio,signal:AbortSignal,minimum=p.seq):Promise<Portfolio>{
    check(p.profile.network===this.config.api,"Wrong deployment");
    const result:SyncResponse & {prefixSeq?:Map<string,bigint>}=p.profile.privateMode?await this.privateRead(p,signal):
      await this.readers.read("/v1/sync",this.payload(p),await this.auth("read"),signal,async response=>{
        const r=decode("SyncResponse",await bytes(response));
        if(r.global_seq<p.seq || r.global_seq<minimum)throw new StaleRead("Replica behind wallet cursor");
        return r;
      });
    const dictionary=await this.metadata(p,result,signal);
    const next=trimmed(patch(p,result,dictionary));
    if(result.prefixSeq)next.prefixSeq=result.prefixSeq;
    signal.throwIfAborted();
    // A portfolio subset must never be recorded as the complete CDN dictionary.
    if(!await this.cache.commit(next,result.denoms_current?undefined:dictionary)){
      const current=await this.cache.load();
      check(current && current.profile.id===p.profile.id,"Wallet changed");
      return current;
    }
    return next;
  }

  // Visible views share one stream via watchVisible. Each hint relies on the
  // watermark saved atomically with its balances.
  async watch(start:Portfolio,signal:AbortSignal,paint:(p:Portfolio)=>void,offline:(reason:string)=>void){
    let p=start,backoff=500,minimum=p.seq;
    while(!signal.aborted){
      try{
        p=await this.sync(p,signal,minimum);
        if(signal.aborted)return;
        paint(p);
        if(p.profile.privateMode){await pause(10000,signal);continue;}
        const response=await this.readers.read("/v1/stream",this.payload(p),await this.auth("read"),signal,async r=>r);
        for await(const seq of invalidations(response)){
          if(signal.aborted)return;
          if(seq<=p.seq)continue;
          minimum=seq;
          p=await this.sync(p,signal,minimum);
          if(signal.aborted)return;
          paint(p);
          backoff=500;
        }
        if(!signal.aborted)throw new Error("Live stream ended");
      }catch(e){
        if(signal.aborted)return;
        offline(e instanceof Error?e.message:"Sync failed");
        const current=await this.cache.load();
        if(!current || current.profile.id!==p.profile.id)return;
        p=current;
        await pause(backoff+Math.random()*200,signal);
        backoff=Math.min(30000,backoff*2);
      }
    }
  }

  async authority(p:Portfolio,query:AuthorityQuery,signal:AbortSignal){
    signal.throwIfAborted();
    check(p.profile.network===this.config.api,"Wrong deployment");
    const q=authorityRequest(p,query);
    return this.readers.read("/v1/authority",encode("AuthorityRequest",q),await this.auth("read"),signal,async response=>{
      const a=decode("Authority",await bytes(response,2*1024*1024));
      if(a.global_seq<p.seq)throw new StaleRead("Replica behind wallet cursor");
      checkAuthority(a,[q.addr_key],q);
      return a;
    });
  }

  async signingKey(p:Portfolio,query:KeyQuery,signal:AbortSignal){
    const q=structuredClone(query);
    check(!p.degraded.includes(q.chainId),"Chain index is degraded");
    const a=await this.authority(p,{...q,view:"key"},signal);
    return signingKey(q,a);
  }

  async history(id:Uint8Array,number:bigint,signal:AbortSignal){
    check(id.length===32 && number>=0n,"Invalid history cursor");
    const response=await this.request(this.config.cdn+"/history/"+hex(id)+".pb.zst",
      {signal:AbortSignal.any([signal,AbortSignal.timeout(10000)]),credentials:"omit",redirect:"error"});
    // The CDN serves Content-Encoding: zstd. Fetch returns decoded bytes.
    const data=await bytes(response,256*1024);
    check(hex(new Uint8Array(await crypto.subtle.digest("SHA-256",Uint8Array.from(data))))===hex(id),"History digest mismatch");
    const bucket=decode("HistoryBucket",data);
    check(bucket.number===number && bucket.entries.length===50 &&
      bucket.previous_bucket.length===(number===0n?0:32),"Invalid history page");
    return bucket;
  }

  async submit(chain:number,tx:Uint8Array,simulate:boolean,signal:AbortSignal,delivery:Delivery=simulate?"sentry":"fast"){
    check(Number.isInteger(chain) && chain>0 && chain<=65535,"Invalid chain");
    check(tx instanceof Uint8Array && tx.length>0 && tx.length<=250000,"Invalid transaction size");
    check(typeof delivery==="string" && Object.hasOwn(deliveryModes,delivery) &&
      (!simulate || delivery==="sentry"),"Invalid delivery mode");
    const raw=Uint8Array.from(tx);
    const request=encode("TxRequest",{chain_id:chain,tx_bytes:simulate?forSimulation(raw):raw,delivery:deliveryModes[delivery]});
    const headers=await this.auth("relay");
    signal.throwIfAborted();
    const endpoint=simulate?"/v1/simulate":delivery==="proposer"?"/v1/broadcast/direct":"/v1/broadcast";
    const response=await this.request(this.config.api+endpoint,{
      method:"POST",body:Uint8Array.from(request),signal:AbortSignal.any([signal,AbortSignal.timeout(15000)]),
      cache:"no-store",credentials:"omit",redirect:"error",referrerPolicy:"no-referrer",
      headers:{"Content-Type":"application/x-protobuf",...headers}
    });
    const result=decode("TxResult",await bytes(response,4096));
    if(!simulate){
      const digest=new Uint8Array(await crypto.subtle.digest("SHA-256",raw));
      check(hex(result.tx_hash)===hex(digest),"Unrecognized broadcast hash");
      const direct=result.accepted_by==="proposer" || result.accepted_by==="following";
      check(["","sentry","backup","proposer","following"].includes(result.accepted_by) &&
        (direct?result.validator.length===20 && result.target_height>0n:result.code!==0 || result.validator.length===0),
        "Unrecognized delivery receipt");
      if(delivery==="proposer" && result.code===0)
        check(result.accepted_by==="proposer" && result.attempts===1 && !result.fallback,"Missing proposer receipt");
    }
    return result;
  }

  /** One committed result from the admitting edge. Never resubmits a transaction. */
  async inclusion(chain:number,hash:Uint8Array,signal:AbortSignal){
    check(Number.isInteger(chain) && chain>0 && chain<=65535 && hash instanceof Uint8Array && hash.length===32,
      "Invalid transaction locator");
    const expected=hex(hash);
    const body=Uint8Array.from(encode("TxWatchRequest",{chain_id:chain,tx_hash:hash}));
    const headers=await this.auth("relay");
    signal.throwIfAborted();
    const response=await this.request(this.config.api+"/v1/tx/stream",{
      method:"POST",body,signal:AbortSignal.any([signal,AbortSignal.timeout(120000)]),
      cache:"no-store",credentials:"omit",redirect:"error",referrerPolicy:"no-referrer",
      headers:{"Content-Type":"application/x-protobuf",Accept:"text/event-stream",...headers}
    });
    check(response.ok,"HTTP "+response.status);
    for await(const {event,data} of events(response,6000)){
      check(event==="included","Unexpected receipt event");
      const tx=decode("TxSummary",fromBase64(data));
      check(tx.chain_id===chain && tx.height>0n && hex(tx.tx_hash)===expected,"Mismatched transaction receipt");
      return tx;
    }
    throw new Error("Inclusion unconfirmed");
  }
}
