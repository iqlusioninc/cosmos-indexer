/** Wallet reader with optional local ADR-036 verification and external signing. */
import {openCache,memoryCache,type WalletCache} from "./cache.ts";
import {Client,type Delivery} from "./client.ts";
import {hasher,rawAddress} from "./key.ts";
import {empty,type Portfolio} from "./portfolio.ts";
import {watchVisible} from "./views.ts";
import {check,hex} from "./wire.ts";
import type {HistoryBucket,Authority} from "./schema.ts";
import type {AuthorityQuery,KeyQuery,SigningKey} from "./authority.ts";
import {messageBytes,receipt,requestSignature,verifyAdr36,
  type Adr36Data,type Adr36Options,type Adr36Receipt,type Adr36Signature,type SignArbitrary} from "./adr36.ts";

export {formatUnits,bonded,reward,rateId,lifecycle} from "./portfolio.ts";
export {hex,unsigned} from "./wire.ts";
export {packetReference} from "./relay.ts";
export {adr36SignBytes,verifyAdr36} from "./adr36.ts";
export type {Adr36Data,Adr36Options,Adr36Receipt,Adr36Signature,SignArbitrary};
export type {AuthorityQuery,KeyQuery,SigningKey};
export type {AuthorityView,KeyPosition} from "./authority.ts";
export type {Portfolio,WalletCache};
export type {Delivery};
export type {TxResult,TxSummary} from "./schema.ts";
export type {CrossChainJourney,DenomMeta,HistoryBucket,Authority,AccountKey,KeyRotation,AuthorityCoverage,
  Permission,GrantLimit,GrantCoin,Withdrawal,AuthorityAction} from "./schema.ts";

export type Account={coinType:number;address:string};
export type WalletOptions={
  api:string;
  cdn?:string;
  backup?:string;
  epoch?:string;
  privateMode?:boolean;
  includeAuthority?:boolean;
  cache?:WalletCache;
  authorize?:()=>Promise<Record<string,string>>;
  request?:typeof fetch;
} & (
  {accounts:readonly Account[];wasm?:Uint8Array;keys?:never} |
  {keys:readonly Uint8Array[];accounts?:never;wasm?:never}
);

export interface PortfolioReader {
  cached():Promise<Portfolio|undefined>;
  sync(signal?:AbortSignal):Promise<Portfolio>;
  watch(signal:AbortSignal,paint:(value:Portfolio)=>void,offline:(reason:string)=>void):Promise<void>;
  history(id:Uint8Array,number:bigint,signal?:AbortSignal):Promise<HistoryBucket>;
  authority(q:AuthorityQuery,signal?:AbortSignal):Promise<Authority>;
  signingKey(q:KeyQuery,signal?:AbortSignal):Promise<SigningKey>;
  verifyAdr36(q:KeyQuery,data:Adr36Data,signature:Adr36Signature,options?:Adr36Options):Promise<boolean>;
  signAdr36(q:KeyQuery,data:Adr36Data,sign:SignArbitrary,options?:Adr36Options):Promise<Adr36Signature>;
  adr36Receipts():Promise<Adr36Receipt[]>;
  clearAdr36Receipts():Promise<void>;
}

/** Use a different opaque slot for each independently managed profile. */
export function openWalletCache(slot:string):Promise<WalletCache>{
  check(typeof slot==="string","Choose an SDK cache slot");
  return openCache(slot);
}

function origin(value:string){
  const url=new URL(value);
  check((url.protocol==="https:" || url.protocol==="http:" && url.hostname==="127.0.0.1") &&
        (value===url.origin || value===url.origin+"/"),"Expected an HTTPS or loopback origin");
  return url.origin;
}

async function keysFor(o:WalletOptions){
  const count=(o.accounts??o.keys)?.length??0;
  check((o.accounts===undefined)!==(o.keys===undefined) && count>=1 && count<=3,
        "Supply one to three public accounts or address keys");
  if(o.keys!==undefined){
    check(o.keys.every(k=>k instanceof Uint8Array && k.length===16) &&
          new Set(o.keys.map(hex)).size===count,"Invalid or duplicate address key");
    return o.keys.map(k=>Uint8Array.from(k));
  }
  const derive=await hasher(o.wasm);
  const keys=o.accounts.map(a=>derive(a.coinType,rawAddress(a.address)));
  // Different human-readable prefixes can identify the same account.
  return [...new Map(keys.map(k=>[hex(k),k])).values()];
}

/** Explicit signed-transaction client. It has no access to keys or portfolio
 * data, never uses a read backup, and never retries a broadcast. */
export function openBroadcaster(options:{
  api:string;authorize:()=>Promise<Record<string,string>>;request?:typeof fetch;
}){
  const api=origin(options.api);
  check(typeof options.authorize==="function","Supply a relay authorization callback");
  const client=new Client({api,cdn:api,auth:"",proofs:false,chains:{}},memoryCache(),options.authorize,options.request);
  return {
    simulate:(chain:number,tx:Uint8Array,signal=new AbortController().signal)=>client.submit(chain,tx,true,signal),
    broadcast:(chain:number,tx:Uint8Array,delivery:Delivery="fast",signal=new AbortController().signal)=>
      client.submit(chain,tx,false,signal,delivery),
    inclusion:(chain:number,hash:Uint8Array,signal=new AbortController().signal)=>client.inclusion(chain,hash,signal),
  };
}

export async function openPortfolio(options:WalletOptions):Promise<PortfolioReader>{
  const api=origin(options.api),cdn=origin(options.cdn??api);
  const backup=options.backup===undefined?undefined:origin(options.backup);
  const {epoch="",privateMode=false,includeAuthority=false}=options;
  check(typeof includeAuthority==="boolean" && !(includeAuthority && privateMode),
    "Permissions require exact-key mode");
  check(typeof epoch==="string" && epoch.length<=128 && typeof privateMode==="boolean",
        "Invalid network epoch or privacy mode");
  const shared=!!options.cache,cache=options.cache??memoryCache();
  const client=new Client({api,cdn,backup,auth:"",proofs:false,chains:{}},cache,
    options.authorize,options.request);
  const keys=await keysFor(options);
  const start=await cache.claim(empty({id:crypto.randomUUID(),keys,privateMode,includeAuthority,network:api,epoch}));
  const profile=start.profile;
  check(profile.network===api && (profile.epoch??"")===epoch && profile.privateMode===privateMode &&
        !!profile.includeAuthority===includeAuthority &&
        profile.keys.length===keys.length && keys.every((k,i)=>hex(k)===hex(profile.keys[i])),
        "Cache belongs to a different wallet, deployment or privacy mode. Check permissions or choose another slot.");
  const id=profile.id;
  async function current(){
    const p=await cache.load();
    check(p && p.profile.id===id,"Wallet changed");
    return p;
  }
  async function signingKey(query:KeyQuery,signal=new AbortController().signal,minimum=0n){
    const q=structuredClone(query);
    const p=await current();
    const binding=await client.signingKey(p.seq>=minimum?p:{...p,seq:minimum},q,signal);
    await current();
    signal.throwIfAborted();
    return binding;
  }
  async function receipts(change?:Adr36Receipt|null){
    check(includeAuthority && cache.receipts,"Local signature receipts unavailable");
    return cache.receipts(id,change);
  }
  async function checkSignature(query:KeyQuery,input:Adr36Data,options:Adr36Options,
    signature?:Adr36Signature,sign?:SignArbitrary){
    const q=structuredClone(query),data=messageBytes(input);
    const {signal,origin,remember=false}=options;
    check(typeof remember==="boolean" && (!remember || cache.receipts),"Local signature receipts unavailable");
    if(remember && origin!==undefined)
      check(new URL(origin).protocol==="https:" && new URL(origin).origin===origin,"Use only an HTTPS origin");
    if(sign)check(!q.height && (!q.position || q.position==="end"),"Cannot sign at a historical height");
    let binding=await signingKey(q,signal);
    if(sign){
      signature=await requestSignature(binding,data,sign);
      // A hardware wallet or approval prompt may have stayed open over
      // several blocks. Resolve again before accepting its response.
      binding=await signingKey(q,signal,binding.globalSeq);
    }
    if(!signature || !await verifyAdr36(binding,data,signature))return;
    signal?.throwIfAborted();
    await current();
    if(remember)await receipts(await receipt(binding,data,sign?"signed":"verified",origin));
    return signature;
  }
  return {
    signingKey,
    async authority(query,signal=new AbortController().signal){
      const q=structuredClone(query);
      const result=await client.authority(await current(),q,signal);
      await current();
      return result;
    },
    async verifyAdr36(q,data,signature,options={}){
      return !!await checkSignature(q,data,options,structuredClone(signature));
    },
    async signAdr36(q,data,sign,options={}){
      check(typeof sign==="function","Select an external signer");
      const signature=await checkSignature(q,data,options,undefined,sign);
      check(signature,"Signature does not match the current account key");
      return signature;
    },
    adr36Receipts:()=>receipts(),
    async clearAdr36Receipts(){await receipts(null);},
    async cached(){
      const p=await current();
      return p.seq?p:undefined;
    },
    async sync(signal=new AbortController().signal){
      signal.throwIfAborted();
      return client.sync(await current(),signal);
    },
    async watch(signal,paint,offline){
      if(signal.aborted)return;
      const p=await current();
      if(!shared)return client.watch(p,signal,paint,offline);
      return watchVisible(client,p,signal,paint,offline);
    },
    async history(bucket,number,signal=new AbortController().signal){
      check(!privateMode,"History is unavailable in prefix mode");
      signal.throwIfAborted();
      await current();
      return client.history(bucket,number,signal);
    }
  };
}
