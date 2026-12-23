// The root is supplied independently by cosmos-header. The CDN can return
// proof bytes but cannot select the root, store, key, or claimed amount.
import {check,hex,unhex} from "./wire.ts";
import {hasher,rawAddress} from "./key.ts";
import {bytes,type Config} from "./client.ts";
import type {Portfolio} from "./portfolio.ts";

export interface Header{network:string; height:string; app_hash:string;}
type Proof={proof:string;value:string;absent:boolean};
type Verifier=(input:string)=>boolean;
type Runtime=typeof globalThis & {
  Go:new()=>{importObject:WebAssembly.Imports;run:(i:WebAssembly.Instance)=>Promise<void>};
  verifyCosmosProof?:Verifier;
};
let ready:Promise<Verifier>|undefined;

async function load():Promise<Verifier>{
  const runtime=globalThis as Runtime;
  const shim="./wasm_exec.js";
  await import(shim);
  const go=new runtime.Go();
  const response=await fetch("proof.wasm");
  const wasm=await WebAssembly.instantiate(await response.arrayBuffer(),go.importObject);
  void go.run(wasm.instance);
  check(runtime.verifyCosmosProof,"Proof engine unavailable");
  return runtime.verifyCosmosProof;
}

export async function proofId(header:Header,key:Uint8Array){
  const input=JSON.stringify(["edge/proof/v1",header.network,header.height,"bank",hex(key)]);
  return hex(new Uint8Array(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(input))));
}

function b64(raw:Uint8Array){return btoa(String.fromCharCode(...raw));}
export function verifyProof(verify:Verifier,header:Header,key:Uint8Array,proof:Proof){
  check(/^[a-f0-9]{64}$/i.test(header.app_hash) && typeof proof.absent==="boolean" &&
    typeof proof.proof==="string" && proof.proof.length<=512000 && typeof proof.value==="string" &&
    proof.value.length<=1024,"Malformed proof bundle");
  const ok=verify(JSON.stringify({store:"bank",root:b64(unhex(header.app_hash)),key:b64(key),
    proof:proof.proof,value:proof.value,absent:proof.absent}));
  check(ok===true,"ICS-23 proof rejected");
  if(proof.absent)return 0n;
  const value=atob(proof.value);
  check(/^\d{1,78}$/.test(value),"Unsupported SDK balance encoding");
  return BigInt(value);
}

export async function verifyBalance(config:Config,p:Portfolio,header:Header,address:string,denom:string,signal:AbortSignal){
  check(config.proofs && !p.profile.privateMode,"Verification unavailable in this mode");
  const chain=Object.values(config.chains).find(c=>c.network===header.network);
  check(chain && typeof header.height==="string" && /^[1-9]\d{0,18}$/.test(header.height) &&
    BigInt(header.height)>1n && typeof header.app_hash==="string" && /^[a-f0-9]{64}$/i.test(header.app_hash),
    "Invalid pinned header");
  check(/^[!-~]{1,256}$/.test(denom),"Invalid raw denomination");
  const raw=rawAddress(address);
  const derive=await hasher();
  check(p.profile.keys.some(k=>hex(k)===hex(derive(chain.coin,raw))),"Address not in this portfolio");
  const key=Uint8Array.of(2,raw.length,...raw,...new TextEncoder().encode(denom));
  const id=await proofId(header,key);
  ready??=load();
  const verify=await ready;
  const response=await fetch(config.cdn+"/proofs/"+id+".json",
    {signal:AbortSignal.any([signal,AbortSignal.timeout(10000)]),redirect:"error",credentials:"omit"});
  check(response.ok,"Proof unavailable at this height");
  const proof:Proof=JSON.parse(new TextDecoder("utf-8",{fatal:true}).decode(await bytes(response,524288)));
  signal.throwIfAborted();
  return verifyProof(verify,header,key,proof);
}
