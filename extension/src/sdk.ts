/** Read-only entry point for a wallet, browser application or Node process. */
import {openCache,memoryCache,type WalletCache} from "./cache.ts";
import {Client} from "./client.ts";
import {hasher,rawAddress} from "./key.ts";
import {empty,type Portfolio} from "./portfolio.ts";
import {watchVisible} from "./views.ts";
import {check,hex} from "./wire.ts";
import type {HistoryBucket} from "./schema.ts";

export {formatUnits,bonded,reward,rateId,lifecycle} from "./portfolio.ts";
export {hex,unsigned} from "./wire.ts";
export {packetReference} from "./relay.ts";
export type {Portfolio,WalletCache};
export type {CrossChainJourney,DenomMeta,HistoryBucket} from "./schema.ts";

export type Account={coinType:number;address:string};
export type WalletOptions={
  api:string;
  cdn?:string;
  backup?:string;
  epoch?:string;
  privateMode?:boolean;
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

export async function openPortfolio(options:WalletOptions):Promise<PortfolioReader>{
  const api=origin(options.api),cdn=origin(options.cdn??api);
  const backup=options.backup===undefined?undefined:origin(options.backup);
  const {epoch="",privateMode=false}=options;
  check(typeof epoch==="string" && epoch.length<=128 && typeof privateMode==="boolean",
        "Invalid network epoch or privacy mode");
  const shared=!!options.cache,cache=options.cache??memoryCache();
  const client=new Client({api,cdn,backup,auth:"",proofs:false,chains:{}},cache,
    options.authorize,options.request);
  const keys=await keysFor(options);
  const start=await cache.claim(empty({id:crypto.randomUUID(),keys,privateMode,network:api,epoch}));
  const profile=start.profile;
  check(profile.network===api && (profile.epoch??"")===epoch && profile.privateMode===privateMode &&
        profile.keys.length===keys.length && keys.every((k,i)=>hex(k)===hex(profile.keys[i])),
        "Cache belongs to a different wallet, deployment or privacy mode. Choose another slot.");
  const id=profile.id;
  async function current(){
    const p=await cache.load();
    check(p && p.profile.id===id,"Wallet changed");
    return p;
  }
  return {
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
