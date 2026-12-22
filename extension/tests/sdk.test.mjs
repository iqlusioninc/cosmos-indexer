import test from "node:test";
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";

import {decode,encode,hex,unhex,unsigned} from "../dist/wire.js";
import {hasher,rawAddress} from "../dist/key.js";
import {Client,invalidations} from "../dist/client.js";
import {empty,patch,reward,formatUnits,lifecycle} from "../dist/portfolio.js";

const key=unhex("4d7ade3dcf34a76b044836df26453f24");
const profile={id:"first",keys:[key],network:"https://edge.example",privateMode:false};
const amount=n=>unhex(BigInt(n).toString(16).padStart(32,"0"));
const response=(n,value,status=2)=>({
  global_seq:BigInt(n),status,
  chains:[{addr_key:key,chain_id:1,balances:[{denom_id:1,amount:amount(value)}]}]
});
const result=(...args)=>decode("SyncResponse",encode("SyncResponse",response(...args)));
const conf={api:profile.network,cdn:"https://cdn.example",auth:"",chains:{}};
const memory=(initial=empty(profile))=>{
  let state=initial;
  return {
    load:async()=>state,reset:async s=>{state=s;},dictionary:async()=>undefined,
    commit:async s=>{
      if(s.profile.id!==state.profile.id || s.seq<state.seq)return false;
      state=s;return true;
    }
  };
};

test("WASM address keys equal Rust for all supported lengths and coin types",async()=>{
  const keyFor=await hasher(readFileSync("dist/key.wasm"));
  for(const {coin,input,key} of JSON.parse(readFileSync("../tests/address.json"))){
    assert.equal(hex(keyFor(coin,rawAddress(input))),key);
  }
  assert.equal(hex(rawAddress("cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqnrql8a")),"00".repeat(20));
  assert.throws(()=>rawAddress("cosmos1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqnrql8b"));
});

test("wire format preserves uint64, packed repeated fields and rejects truncation",()=>{
  const n=2n**64n-1n;
  assert.equal(result(n,n).global_seq,n);
  assert.deepEqual(decode("SyncResponse",unhex("3203010203")).degraded_chains,[1,2,3]);
  assert.throws(()=>decode("SyncResponse",unhex("1080")));
  assert.throws(()=>decode("SyncResponse",unhex("1a110a")));
  assert.throws(()=>encode("SyncRequest",{known_global_seq:n+1n}));
  const bytes=encode("SyncRequest",{addr_keys:[key],known_global_seq:42n,include_journeys:true});
  assert.equal(hex(bytes),"0a10"+hex(key)+"102a2001");
});

test("delta tombstones remove assets without mutating cached state",()=>{
  const start=patch(empty(profile),result(5,20),new Map());
  const next=patch(start,result(6,0,1),new Map());
  assert.equal(next.balances.size,0);
  assert.equal(start.balances.size,1);
  assert.throws(()=>patch(next,result(5,1),new Map()),/behind/);
  const wrong=result(7,2);
  wrong.chains[0].addr_key.fill(0);
  assert.throws(()=>patch(next,wrong,new Map()),/owner/);
});

test("stake calculation never uses floating-point token math",()=>{
  const stake={validator:key,kind:"DELEGATION",denom_id:1,start_ratio:"2.75",reward_stake:"123456789123456789123.125"};
  const rate={validator:key,denom_id:1,reward_ratio:new TextEncoder().encode("3.25")};
  assert.equal(reward(stake,rate),61728394561728394561n);
  assert.equal(reward({...stake,start_ratio:"4"},rate),null);
  assert.equal(formatUnits(100001234560000000n,18),"0.10000123456");
  assert.equal(lifecycle({lifecycle:"DEPRECATED_MIGRATE",pause_at_ms:42n},42),"PAUSED_MANUAL_REDEEM");
});

test("SSE split frames, CRLF and comments",async()=>{
  const reader=new ReadableStream({start(c){
    for(const s of [": ping\r\n\r\neve","nt: sync\r\nda","ta: 17\r","\n\r\nevent: sync\ndata: 21\n\n"])
      c.enqueue(new TextEncoder().encode(s));
    c.close();
  }});
  const events=invalidations(new Response(reader,{headers:{"content-type":"text/event-stream"}}));
  assert.deepEqual(await Array.fromAsync(events),[17n,21n]);
});

test("browser fetch receives the global object as its receiver",async()=>{
  const cache=memory();
  const client=new Client(conf,cache,undefined,async function(){
    if(this!==globalThis)throw new TypeError("Illegal invocation");
    return new Response(encode("SyncResponse",response(3,19)));
  });
  const next=await client.sync(await cache.load(),new AbortController().signal);
  assert.equal(next.seq,3n);
});

test("one warm request, persisted cursor and no wallet data in URLs",async()=>{
  const cache=memory();
  const calls=[];
  const client=new Client(conf,cache,undefined,async (url,opts)=>{
    calls.push(url);
    assert.equal(opts.method,"POST");
    const q=decode("SyncRequest",opts.body);
    if(calls.length===1)return new Response(encode("SyncResponse",response(3,19)));
    assert.equal(q.known_global_seq,3n);
    return new Response(encode("SyncResponse",{global_seq:20n}));
  });
  const signal=new AbortController().signal;
  await client.sync(await cache.load(),signal);
  const next=await client.sync(await cache.load(),signal);
  assert.equal(next.seq,20n);
  assert.equal(next.balances.size,1);
  assert.deepEqual(calls,[conf.api+"/v1/sync",conf.api+"/v1/sync"]);
});

test("a failed prefix read never falls back to exact keys",async()=>{
  const calls=[];
  const p=empty({...profile,privateMode:true});
  const client=new Client(conf,memory(p),undefined,async url=>{
    calls.push(url);
    return new Response("",{status:404});
  });
  await assert.rejects(client.sync(p,new AbortController().signal),/Exact keys/);
  assert.deepEqual(calls,[conf.api+"/v1/bucket/4d7ad"]);
});

test("reset during a network request cannot resurrect the old wallet",async()=>{
  const cache=memory();
  const client=new Client(conf,cache,undefined,async()=>{
    await cache.reset(empty({...profile,id:"second"}));
    return new Response(encode("SyncResponse",response(9,1)));
  });
  await assert.rejects(client.sync(await cache.load(),new AbortController().signal),/Wallet changed/);
});

test("prefix groups cannot regress a newer key in a multi-account wallet",async()=>{
  const second=unhex("ff00112233445566778899aabbccddee");
  const p=empty({...profile,keys:[key,second],privateMode:true});
  const cache=memory(p);
  let seq=30n;
  const client=new Client(conf,cache,undefined,async url=>{
    const primary=url.endsWith("4d7ad");
    const owner=primary?key:second;
    const keys=Array.from({length:5},(_,i)=>{
      const k=owner.slice();k[15]^=i;return k;
    });
    const global_seq=primary?seq:10n;
    return new Response(encode("BucketResponse",{global_seq,addr_keys:keys,
      accounts:keys.map(()=>({global_seq,status:2}))}));
  });
  const signal=new AbortController().signal;
  const current=await client.sync(p,signal);
  assert.equal(current.seq,10n);
  seq=29n;
  await assert.rejects(client.sync(current,signal),/behind local cache/);
  assert.equal((await cache.load()).prefixSeq.get(hex(key)),30n);
});

test("a stalled SSE stream is cancelled",async()=>{
  let cancelled=false;
  const response=new Response(new ReadableStream({cancel(){cancelled=true}}),
    {headers:{"content-type":"text/event-stream"}});
  await assert.rejects(invalidations(response,5).next(),/timed out/);
  assert.ok(cancelled);
});

test("F1 slash history uses period boundaries and truncates at 18 places",()=>{
  const stake={validator:key,kind:"DELEGATION",denom_id:1,start_ratio:"1",reward_stake:"100",shares:"100",
    start_period:1n,start_height:15n};
  const rate={validator:key,denom_id:1,reward_ratio:new TextEncoder().encode("2.5"),period:5n,
    tokens:"800",total_shares:"1000",
    slashes:[{height:12n,period:1n,reward_ratio:"1",fraction:".3"},
      {height:19n,period:3n,reward_ratio:"1.5",fraction:"0.2"}]};
  assert.equal(reward(stake,rate),130n);
  assert.equal(reward(stake,{...rate,removed:true}),null);
  assert.equal(reward(stake,{...rate,tokens:"100"}),null);
  assert.equal(reward({...stake,start_period:3n,start_ratio:"1.5",reward_stake:"80"},rate),80n);
});

test("Injective high-precision deposits round-trip across the 128 bit boundary",()=>{
  const total=unhex((10n**39n).toString(16).padStart(64,"0"));
  const r=result(3, 42);
  r.chains[0].subaccounts=[{denom_id:1,nonce:new Uint8Array(12),total,available:amount(10),scale:18}];
  const wallet=patch(empty(profile),decode("SyncResponse",encode("SyncResponse",r)),new Map());
  const value=Array.from(wallet.margin.values())[0].value;
  assert.equal(formatUnits(unsigned(value.total),18+value.scale),"1,000");
  assert.throws(()=>unsigned(new Uint8Array(32)));
  assert.throws(()=>unsigned(new Uint8Array(17)));
});

test("Noble pause and manual redemption have separate calendar boundaries",()=>{
  const entries=JSON.parse(readFileSync("../config/chains.json")).dictionary.entries;
  const legacy=entries.filter(d=>d.symbol==="USDC.n");
  assert.ok(legacy.length>=4);
  for(const d of legacy){
    assert.equal(lifecycle(d,Date.parse("2027-01-11T23:59:59Z")),"DEPRECATED_MIGRATE");
    assert.equal(lifecycle(d,Date.parse("2027-01-12T00:00:00Z")),"PAUSED");
    assert.equal(lifecycle(d,Date.parse("2027-01-13T00:00:00Z")),"PAUSED_MANUAL_REDEEM");
  }
});
