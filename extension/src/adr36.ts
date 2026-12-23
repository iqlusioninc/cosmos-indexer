/** Local Keplr-compatible ADR-036 verification against an indexed key.
 * No network calls, key storage, payload persistence or automatic signing.
 */
import type {SigningKey} from "./authority.ts";
import {rawAddress} from "./key.ts";
import {check,hex} from "./wire.ts";

export type Adr36Signature={pub_key:{type:string;value:string};signature:string};
export type SignArbitrary=(network:string,signer:string,data:Uint8Array)=>Promise<Adr36Signature>;
export type Adr36Data=string|Uint8Array;
export type Adr36Receipt={
  action:"verified"|"signed";network:string;signer:string;height:bigint;
  position:"end"|"before"|"after";txIndex?:number;observedAt:number;
  signBytesSha256:string;origin?:string;
};
export type Adr36Options={signal?:AbortSignal;remember?:boolean;origin?:string};

const utf8=new TextEncoder();
function base64(raw:Uint8Array){
  let s="";
  for(let i=0;i<raw.length;i+=4096)s+=String.fromCharCode(...raw.subarray(i,i+4096));
  return btoa(s);
}
function decode(value:string,size:number){
  check(typeof value==="string" && value.length===4*Math.ceil(size/3),"Invalid ADR-036 signature length");
  const raw=Uint8Array.from(atob(value),c=>c.charCodeAt(0));
  check(raw.length===size && base64(raw)===value,"Expected canonical base64");
  return raw;
}
export function messageBytes(data:Adr36Data){
  check(typeof data==="string" || data instanceof Uint8Array,"Expected UTF-8 text or message bytes");
  const bytes=typeof data==="string"?utf8.encode(data):Uint8Array.from(data);
  check(bytes.length>0 && bytes.length<=65536,"Use 1 to 65,536 bytes of message data");
  return bytes;
}
export function adr36SignBytes(signer:string,data:Adr36Data):Uint8Array{
  check(/^[a-z0-9]+1[a-z0-9]+$/.test(signer) && rawAddress(signer).length>0 &&
    !/^(?:0x)?(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(signer),"Expected a Bech32 signer");
  // Fixed, recursively sorted Amino JSON. The signer remains the stable
  // account address after rotation, even if its new key derives elsewhere.
  return utf8.encode(JSON.stringify({account_number:"0",chain_id:"",fee:{amount:[],gas:"0"},memo:"",
    msgs:[{type:"sign/MsgSignData",value:{data:base64(messageBytes(data)),signer}}],sequence:"0"}));
}

function indexedKey(binding:SigningKey){
  const {key,scope,height,position,txIndex}=binding;
  check(scope.seeded && !scope.partial && scope.modules.includes("auth") &&
    key.chain_id===scope.chain_id && key.address.startsWith(scope.hrp+"1") &&
    height>=scope.since_height && height<=scope.height && key.height<=height &&
    !key.removed && (!key.witnessed_before || (position==="before" && height===key.height &&
      txIndex===key.tx_index)),"No complete indexed key at this position");
  if(position!=="end" && height===key.height && !key.witnessed_before)
    check(key.ordered && txIndex!==undefined && (position==="before"?key.tx_index<txIndex:key.tx_index<=txIndex),
      "Ambiguous signing key for transaction");
  const value=key.key_bytes;
  check(key.key_type==="/cosmos.crypto.secp256k1.PubKey" &&
    value.length===35 && value[0]===10 && value[1]===33 && (value[2]===2 || value[2]===3),
    "ADR-036 verification supports indexed Cosmos secp256k1 keys only");
  return value.slice(2);
}

export async function verifyAdr36(binding:SigningKey,data:Adr36Data,signature:Adr36Signature):Promise<boolean>{
  const key=indexedKey(binding);
  const bytes=adr36SignBytes(binding.key.address,data);
  if(signature?.pub_key?.type!=="tendermint/PubKeySecp256k1")return false;
  const {verifyCompact}=await import("./secp256k1.js");
  try{
    const supplied=decode(signature.pub_key.value,33);
    return hex(key)===hex(supplied) && verifyCompact(decode(signature.signature,64),bytes,key);
  }catch{return false;}
}

/** Explicit caller consent is required for each receipt. The optional web
 * origin is local context supplied by the caller. It isn't part of ADR-036. */
export async function receipt(binding:SigningKey,data:Adr36Data,action:Adr36Receipt["action"],origin?:string):Promise<Adr36Receipt>{
  if(origin!==undefined){
    const url=new URL(origin);
    check(url.protocol==="https:" && origin===url.origin,"Use only an HTTPS origin for the local label");
  }
  const hash=await crypto.subtle.digest("SHA-256",Uint8Array.from(adr36SignBytes(binding.key.address,data)));
  return {action,network:binding.scope.network,signer:binding.key.address,height:binding.height,
    position:binding.position,txIndex:binding.txIndex,observedAt:Date.now(),signBytesSha256:hex(new Uint8Array(hash)),origin};
}

export async function requestSignature(binding:SigningKey,data:Uint8Array,sign:SignArbitrary):Promise<Adr36Signature>{
  indexedKey(binding);
  check(binding.position==="end" && binding.height===binding.scope.height,"Use a current signing key");
  const signature=await sign(binding.scope.network,binding.key.address,Uint8Array.from(data));
  return {pub_key:{type:signature.pub_key.type,value:signature.pub_key.value},signature:signature.signature};
}
