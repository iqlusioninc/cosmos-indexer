// Reflection over the small descriptor subset emitted by tools/generate.py.
import { schema, type Messages } from "./schema.ts";

type Field = readonly [string,string,boolean];
const types: Record<string, Record<number, Field>> = schema;
const text = new TextEncoder();
const utf8 = new TextDecoder("utf-8",{fatal:true});
const MAX = 8 * 1024 * 1024;

export function check(ok:unknown, why:string): asserts ok {
  if (!ok) throw new Error(why);
}
export function hex(bytes:Uint8Array):string {
  return Array.from(bytes,b=>b.toString(16).padStart(2,"0")).join("");
}
export function unhex(s:string):Uint8Array {
  check(s.length%2===0 && /^[\da-f]*$/i.test(s),"Invalid hex");
  return Uint8Array.from(s.match(/../g) ?? [],v=>parseInt(v,16));
}
export function unsigned(bytes:Uint8Array):bigint {
  check(bytes.length===16 || (bytes.length===32 && bytes.subarray(0,16).some(b=>b!==0)),
    "Expected a canonical 128-bit or 256-bit amount");
  return BigInt("0x"+hex(bytes));
}

export function variable(n:bigint):number[] {
  check(n>=0n && n<1n<<64n,"Unsigned integer out of range");
  const bytes=[];
  while(n>=128n){bytes.push(Number(n&127n)|128); n>>=7n;}
  bytes.push(Number(n));
  return bytes;
}

export class Reader {
  data:Uint8Array;
  pos=0;
  constructor(data:Uint8Array){
    check(data.length<=MAX,"Response too large");
    this.data=data;
  }
  get more(){return this.pos<this.data.length;}
  take(size:number){
    check(Number.isSafeInteger(size) && size>=0 && this.pos+size<=this.data.length,"Truncated field");
    const start=this.pos;
    this.pos+=size;
    return this.data.subarray(start,this.pos);
  }
  integer():bigint {
    let x=0n;
    for(let i=0;i<10;i++){
      check(this.more,"Truncated varint");
      const b=this.data[this.pos++];
      check(i!==9 || b<2,"Malformed varint");
      x|=BigInt(b&127)<<BigInt(i*7);
      if(b<128)return x;
    }
    throw new Error("Invalid integer");
  }
  field(){return this.take(Number(this.integer()));}
  skip(wire:number){
    if(wire===0)this.integer();
    else if(wire===2)this.field();
    else if(wire===1 || wire===5)this.take(wire===1?8:4);
    else throw new Error("Unsupported wire type");
  }
}

function scalar(type:string){return ["uint64","uint32","int32","bool"].includes(type);}
function integer(type:string,x:bigint){
  if(type==="uint64")return x;
  check(x<=0xffffffffn,"Invalid uint32");
  return type==="bool"?x!==0n:Number(x);
}
function zero(type:string):unknown {
  if(type==="uint64")return 0n;
  if(type==="bool")return false;
  if(type==="bytes")return new Uint8Array();
  if(type==="string")return "";
  return 0;
}

function read(name:string,bytes:Uint8Array):Record<string,unknown> {
  const table=types[name], result:Record<string,unknown>={};
  for(const [field,type,many] of Object.values(table))result[field]=many?[]:zero(type);
  const r=new Reader(bytes);
  while(r.more){
    const key=Number(r.integer());
    check(key>=8 && key<=0xffffffff,"Invalid protobuf tag");
    const spec=table[key>>>3], wire=key&7;
    if(!spec){r.skip(wire); continue;}
    const [field,type,many]=spec;
    const push=(v:unknown)=>{
      if(many){
        const list=result[field] as unknown[];
        check(list.length<100000,"Oversized collection");
        list.push(v);
      }else result[field]=v;
    };
    if(many && scalar(type) && wire===2){
      const packed=new Reader(r.field());
      while(packed.more)push(integer(type,packed.integer()));
    }else if(scalar(type)){
      check(wire===0,"Invalid numeric wire type");
      push(integer(type,r.integer()));
    }else{
      check(wire===2,"Invalid message wire type");
      const data=r.field();
      push(type==="bytes"?data.slice():type==="string"?utf8.decode(data):read(type,data));
    }
  }
  return result;
}
export function decode<N extends keyof Messages>(type:N,data:Uint8Array):Messages[N]{
  return read(type,data) as unknown as Messages[N];
}

function write(name:string,input:Record<string,unknown>):Uint8Array{
  const data:number[]=[];
  for(const [tag,[key,type,many]] of Object.entries(types[name])){
    if(input[key]===undefined)continue;
    const entries=many ? input[key] as unknown[] : [input[key]];
    for(const value of entries){
      if(scalar(type)){
        const n=BigInt(value as bigint|number|boolean);
        if(!many && n===0n)continue;
        check(type==="uint64" || n<=0xffffffffn,"Integer too large");
        data.push(...variable(BigInt(Number(tag)*8)),...variable(n));
      }else{
        const raw=type==="bytes"?value as Uint8Array:
          type==="string"?text.encode(String(value)):write(type,value as Record<string,unknown>);
        if(!many && raw.length===0)continue;
        data.push(...variable(BigInt(Number(tag)*8+2)),...variable(BigInt(raw.length)));
        for(const b of raw)data.push(b);
      }
      check(data.length<=MAX,"Request too large");
    }
  }
  return Uint8Array.from(data);
}
export function encode<N extends keyof Messages>(type:N,message:Partial<Messages[N]>):Uint8Array{
  return write(type,message as Record<string,unknown>);
}
