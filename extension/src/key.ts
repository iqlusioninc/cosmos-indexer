import {check,unhex} from "./wire.ts";

// Decode canonical BIP-173 Bech32 account strings. The caller chooses the
// derivation coin type independently of the human-readable chain prefix.
export function rawAddress(input:string):Uint8Array {
  if(/^(0x)?([0-9a-f]{40}|[0-9a-f]{64})$/i.test(input))return unhex(input.replace(/^0x/i,""));
  check(input===input.toLowerCase() && input.length<=90,"Enter a lowercase Bech32 or hex address");
  const at=input.lastIndexOf("1");
  const prefix=input.slice(0,at);
  check(at>=1 && /^[!-~]+$/.test(prefix) && at<input.length-6,"Invalid Bech32 prefix");
  const parts=Array.from(input.slice(at+1),c=>"qpzry9x8gf2tvdw0s3jn54khce6mua7l".indexOf(c));
  check(parts.every(v=>v>=0),"Invalid Bech32 letter");
  const chars=Array.from(prefix,c=>c.charCodeAt(0));
  let checksum=1;
  for(const v of [...chars.map(c=>c>>5),0,...chars.map(c=>c&31),...parts]){
    const top=checksum>>>25;
    checksum=((checksum&0x1ffffff)<<5)^v;
    [0x3b6a57b2,0x26508e6d,0x1ea119fa,0x3d4233dd,0x2a1462b3].forEach((gen,i)=>{
      if((top>>>i)&1)checksum^=gen;
    });
  }
  check(checksum===1,"Invalid address checksum");
  let n=0,bits=0;
  const bytes=[];
  for(const part of parts.slice(0,-6)){
    n=(n<<5)|part; bits+=5;
    if(bits>=8){bits-=8;bytes.push((n>>>bits)&255);}
  }
  check(bits<5 && (n&((1<<bits)-1))===0 && [20,32].includes(bytes.length),"Invalid Bech32 account length");
  return Uint8Array.from(bytes);
}

type HashAPI={memory:WebAssembly.Memory,input:()=>number,address:(coin:number,length:number)=>number};
export async function hasher(module?:Uint8Array){
  const wasm=module ?? new Uint8Array(await (await fetch(new URL("key.wasm",import.meta.url))).arrayBuffer());
  const instance=await WebAssembly.instantiate(Uint8Array.from(wasm));
  const h=instance.instance.exports as unknown as HashAPI;
  return (coin:number,raw:Uint8Array):Uint8Array=>{
    check(Number.isInteger(coin) && coin>=0 && coin<=0xffffffff,"Invalid coin type");
    check([20,32].includes(raw.length),"Invalid account length");
    new Uint8Array(h.memory.buffer,h.input(),raw.length).set(raw);
    const ptr=h.address(coin,raw.length);
    check(ptr!==0,"Address derivation failed");
    return new Uint8Array(h.memory.buffer,ptr,16).slice();
  };
}
